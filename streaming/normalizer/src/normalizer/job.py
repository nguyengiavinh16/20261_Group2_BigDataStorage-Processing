"""PyFlink job: raw.trades.*.v1 (+ optional raw.eth.transfers.v1) -> canonical.* + dlq.normalizer.v1 (ING-06/11).

Pure logic (`process_raw_record`, `process_onchain_record`) lives outside PyFlink imports
so unit tests run without a Flink cluster.
"""

from __future__ import annotations

import argparse
import json

from cryptoguard_common.config import load_config
from cryptoguard_common.contracts import topic
from cryptoguard_common.log import get_logger
from normalizer.normalize import NormalizerPipeline, normalize_envelope

RAW_TRADES_TOPIC_PATTERN = r"^raw\.trades\..*\.v1$"
RAW_ETH_TOPIC = "raw.eth.transfers.v1"
DEDUP_TTL_MINUTES = 10


def process_raw_record(
    raw_value: str,
    *,
    source_topic: str = "raw.trades.unknown.v1",
    partition: int | None = None,
    offset: int | None = None,
    key: str | None = None,
) -> tuple[list[dict], list[dict]]:
    """Pure wrapper called by PyFlink ProcessFunction and offline unit tests."""
    return normalize_envelope(
        raw_value,
        source_topic=source_topic,
        partition=partition,
        offset=offset,
        key=key,
    )


def process_onchain_record(
    raw_value: str,
    *,
    source_topic: str = RAW_ETH_TOPIC,
    partition: int | None = None,
    offset: int | None = None,
    key: str | None = None,
    pipeline: NormalizerPipeline | None = None,
    required_confirmations: int = 12,
) -> tuple[list[dict], list[dict]]:
    """Pure wrapper called by PyFlink on-chain ProcessFunction and offline unit tests."""
    pipe = pipeline or NormalizerPipeline(required_confirmations=required_confirmations)
    return pipe.process_onchain_raw(
        raw_value,
        source_topic=source_topic,
        partition=partition,
        offset=offset,
        key=key,
    )


def build_and_execute_flink_job(
    cfg: dict | None = None,
    *,
    from_beginning: bool = False,
    parallelism: int | None = None,
    with_eth: bool = False,
) -> None:
    """Build and execute the PyFlink DataStream job."""
    cfg = cfg or load_config()
    log = get_logger("normalizer.flink")

    canonical_topic = "canonical.trades.v1"
    onchain_topic = "canonical.onchain_transfers.v1"
    dlq_topic = "dlq.normalizer.v1"
    topic(canonical_topic)
    topic(dlq_topic)
    if with_eth:
        topic(RAW_ETH_TOPIC)
        topic(onchain_topic)

    from pyflink.common import Duration, SimpleStringSchema, Time, Types, WatermarkStrategy
    from pyflink.common.watermark_strategy import TimestampAssigner
    from pyflink.datastream import (
        KeyedProcessFunction,
        OutputTag,
        ProcessFunction,
        RuntimeContext,
        StreamExecutionEnvironment,
    )
    from pyflink.datastream.connectors.kafka import (
        DeliveryGuarantee,
        KafkaOffsetsInitializer,
        KafkaRecordSerializationSchema,
        KafkaSink,
        KafkaSource,
    )
    from pyflink.datastream.state import StateTtlConfig, ValueStateDescriptor

    env = StreamExecutionEnvironment.get_execution_environment()
    par = parallelism or int(cfg.get("flink", {}).get("parallelism", 1))
    if par > 0:
        env.set_parallelism(par)

    ckpt_ms = int(cfg.get("flink", {}).get("checkpoint_interval_seconds", 30)) * 1000
    env.enable_checkpointing(ckpt_ms)

    offsets = (
        KafkaOffsetsInitializer.earliest()
        if from_beginning
        else KafkaOffsetsInitializer.committed_offsets(
            KafkaOffsetsInitializer.earliest()
        )
    )
    bootstrap = cfg["kafka"]["bootstrap_servers"]
    watermark_s = int(cfg.get("detector", {}).get("watermark_seconds", 5))

    kafka_source = (
        KafkaSource.builder()
        .set_bootstrap_servers(bootstrap)
        .set_topic_pattern(RAW_TRADES_TOPIC_PATTERN)
        .set_group_id("cg-normalizer")
        .set_starting_offsets(offsets)
        .set_value_only_deserializer(SimpleStringSchema())
        .build()
    )

    dlq_tag = OutputTag("dlq-normalizer", Types.STRING())

    class AdaptProcessFunction(ProcessFunction):
        def process_element(self, value: str, ctx: ProcessFunction.Context):  # type: ignore[override]
            trades, dlqs = process_raw_record(value, source_topic="raw.trades.stream.v1")
            for d in dlqs:
                yield dlq_tag, json.dumps(d, separators=(",", ":"))
            for t in trades:
                yield json.dumps(t, separators=(",", ":"))

    class EventIdDedupFunction(KeyedProcessFunction):
        def __init__(self) -> None:
            self._seen_state = None
            self._dup_counter = None

        def open(self, runtime_context: RuntimeContext) -> None:
            ttl_cfg = (
                StateTtlConfig.new_builder(Time.minutes(DEDUP_TTL_MINUTES))
                .set_update_type(StateTtlConfig.UpdateType.OnCreateAndWrite)
                .set_state_visibility(StateTtlConfig.StateVisibility.NeverReturnExpired)
                .build()
            )
            desc = ValueStateDescriptor("seen_event_id", Types.BOOLEAN())
            desc.enable_time_to_live(ttl_cfg)
            self._seen_state = runtime_context.get_state(desc)
            self._dup_counter = runtime_context.get_metric_group().counter(
                "cg_normalizer_duplicates_total"
            )

        def process_element(self, value: str, ctx: KeyedProcessFunction.Context):  # type: ignore[override]
            assert self._seen_state is not None
            if self._seen_state.value():
                if self._dup_counter is not None:
                    self._dup_counter.inc()
                return
            self._seen_state.update(True)
            yield value

    class TradeTimestampAssigner(TimestampAssigner):
        def extract_timestamp(self, value: str, record_timestamp: int) -> int:
            try:
                return int(json.loads(value)["event_ts_us"]) // 1000
            except Exception:  # noqa: BLE001
                return record_timestamp

    raw_stream = env.from_source(kafka_source, WatermarkStrategy.no_watermarks(), "kafka-raw-trades")
    adapted = raw_stream.process(AdaptProcessFunction(), output_type=Types.STRING())
    dlq_stream = adapted.get_side_output(dlq_tag)

    wm_strategy = WatermarkStrategy.for_bounded_out_of_orderness(
        Duration.of_seconds(watermark_s)
    ).with_timestamp_assigner(TradeTimestampAssigner())

    deduped = (
        adapted.assign_timestamps_and_watermarks(wm_strategy)
        .key_by(lambda s: json.loads(s)["event_id"], key_type=Types.STRING())
        .process(EventIdDedupFunction(), output_type=Types.STRING())
    )

    canonical_sink = (
        KafkaSink.builder()
        .set_bootstrap_servers(bootstrap)
        .set_record_serializer(
            KafkaRecordSerializationSchema.builder()
            .set_topic(canonical_topic)
            .set_key_serialization_schema(SimpleStringSchema())
            .set_value_serialization_schema(SimpleStringSchema())
            .build()
        )
        .set_delivery_guarantee(DeliveryGuarantee.AT_LEAST_ONCE)
        .build()
    )

    dlq_sink = (
        KafkaSink.builder()
        .set_bootstrap_servers(bootstrap)
        .set_record_serializer(
            KafkaRecordSerializationSchema.builder()
            .set_topic(dlq_topic)
            .set_value_serialization_schema(SimpleStringSchema())
            .build()
        )
        .set_delivery_guarantee(DeliveryGuarantee.AT_LEAST_ONCE)
        .build()
    )

    deduped.sink_to(canonical_sink).name("sink-canonical-trades")

    if with_eth:
        req_conf = int(cfg.get("ethereum", {}).get("confirmations", 12))

        class OnchainAdaptProcessFunction(ProcessFunction):
            def __init__(self) -> None:
                self._pipeline: NormalizerPipeline | None = None

            def open(self, runtime_context: RuntimeContext) -> None:
                self._pipeline = NormalizerPipeline(required_confirmations=req_conf)

            def process_element(self, value: str, ctx: ProcessFunction.Context):  # type: ignore[override]
                transfers, dlqs = process_onchain_record(
                    value,
                    source_topic=RAW_ETH_TOPIC,
                    pipeline=self._pipeline,
                    required_confirmations=req_conf,
                )
                for d in dlqs:
                    yield dlq_tag, json.dumps(d, separators=(",", ":"))
                for tr in transfers:
                    yield json.dumps(tr, separators=(",", ":"))

        eth_source = (
            KafkaSource.builder()
            .set_bootstrap_servers(bootstrap)
            .set_topics(RAW_ETH_TOPIC)
            .set_group_id("cg-normalizer-eth")
            .set_starting_offsets(offsets)
            .set_value_only_deserializer(SimpleStringSchema())
            .build()
        )
        eth_raw = env.from_source(eth_source, WatermarkStrategy.no_watermarks(), "kafka-raw-eth")
        eth_adapted = eth_raw.process(OnchainAdaptProcessFunction(), output_type=Types.STRING())
        dlq_stream = dlq_stream.union(eth_adapted.get_side_output(dlq_tag))

        onchain_sink = (
            KafkaSink.builder()
            .set_bootstrap_servers(bootstrap)
            .set_record_serializer(
                KafkaRecordSerializationSchema.builder()
                .set_topic(onchain_topic)
                .set_key_serialization_schema(SimpleStringSchema())
                .set_value_serialization_schema(SimpleStringSchema())
                .build()
            )
            .set_delivery_guarantee(DeliveryGuarantee.AT_LEAST_ONCE)
            .build()
        )
        eth_adapted.sink_to(onchain_sink).name("sink-canonical-onchain")

    dlq_stream.sink_to(dlq_sink).name("sink-dlq-normalizer")

    log.info(f"executing PyFlink normalizer bootstrap={bootstrap} parallelism={par} with_eth={with_eth}")
    env.execute("cryptoguard-normalizer")


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Run PyFlink stream normalizer")
    parser.add_argument("--from-beginning", action="store_true")
    parser.add_argument("--parallelism", type=int, default=None)
    parser.add_argument("--with-eth", action="store_true", help="Also consume raw.eth.transfers.v1")
    args = parser.parse_args(argv)
    build_and_execute_flink_job(
        from_beginning=args.from_beginning,
        parallelism=args.parallelism,
        with_eth=args.with_eth,
    )


if __name__ == "__main__":
    main()
