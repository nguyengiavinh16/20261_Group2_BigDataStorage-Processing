"""PyFlink job: raw.trades.*.v1 (+ optional raw.eth.transfers.v1) -> canonical.* + dlq.normalizer.v1 (ING-06/11).

Pure helpers (`process_raw_record`, `process_onchain_record`, `kafka_source_options`, `kafka_sink_options`,
`encode_kafka_record`, `decode_source_row`) live outside PyFlink imports so unit tests run without a Flink cluster.
"""

from __future__ import annotations

import argparse
import json

from cryptoguard_common.config import load_config
from cryptoguard_common.contracts import topic
from cryptoguard_common.log import get_logger
from normalizer.gaps import EnvelopeSeqGapTracker
from normalizer.metrics import FlinkNormalizerMetrics
from normalizer.normalize import (
    MAX_BLOCK_TS_CACHE,
    NormalizerPipeline,
    normalize_envelope,
    normalize_onchain_envelope,
)
from normalizer.onchain import onchain_dedup_key, promote_confirmed_transfers

RAW_TRADES_TOPIC_PATTERN = r"^raw\.trades\..*\.v1$"
RAW_ETH_TOPIC = "raw.eth.transfers.v1"
CANONICAL_TRADES_TOPIC = "canonical.trades.v1"
CANONICAL_ONCHAIN_TOPIC = "canonical.onchain_transfers.v1"
DLQ_TOPIC = "dlq.normalizer.v1"
DEDUP_TTL_MINUTES = 10
ONCHAIN_DEDUP_TTL_MINUTES = 30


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
    """Pure wrapper called by offline unit tests and stateful pipelines."""
    pipe = pipeline or NormalizerPipeline(required_confirmations=required_confirmations)
    return pipe.process_onchain_raw(
        raw_value,
        source_topic=source_topic,
        partition=partition,
        offset=offset,
        key=key,
    )


def kafka_source_options(
    cfg: dict,
    *,
    topic_pattern: str | None = None,
    topic_name: str | None = None,
    group_id: str = "cg-normalizer",
    from_beginning: bool = False,
) -> dict[str, str]:
    """Build Flink Kafka Table source options exposing metadata (`topic`, `partition`, `offset`)."""
    if bool(topic_pattern) == bool(topic_name):
        raise ValueError("Provide exactly one of topic_pattern or topic_name")
    options: dict[str, str] = {
        "properties.bootstrap.servers": cfg["kafka"]["bootstrap_servers"],
        "properties.group.id": group_id,
        "properties.enable.auto.commit": "false",
        "key.format": "raw",
        "key.fields": "record_key",
        "value.format": "raw",
        "value.fields-include": "EXCEPT_KEY",
    }
    if topic_pattern:
        options["topic-pattern"] = topic_pattern
        options["properties.partition.discovery.interval.ms"] = "30000"
    else:
        assert topic_name is not None
        topic(topic_name)
        options["topic"] = topic_name
    if from_beginning:
        options["scan.startup.mode"] = "earliest-offset"
    else:
        options["scan.startup.mode"] = "group-offsets"
        options["properties.auto.offset.reset"] = "earliest"
    return options


def kafka_sink_options(cfg: dict, topic_name: str) -> dict[str, str]:
    """Build Flink Kafka Table sink options with explicit key column and AT_LEAST_ONCE."""
    topic(topic_name)
    options: dict[str, str] = {
        "topic": topic_name,
        "properties.bootstrap.servers": cfg["kafka"]["bootstrap_servers"],
        "key.format": "raw",
        "key.fields": "record_key",
        "value.format": "raw",
        "value.fields-include": "EXCEPT_KEY",
        "sink.delivery-guarantee": "at-least-once",
    }
    for key, value in cfg.get("kafka", {}).get("producer", {}).items():
        encoded = str(value).lower() if isinstance(value, bool) else str(value)
        options[f"properties.{key.replace('_', '.')}"] = encoded
    return options


def encode_kafka_record(record: dict, topic_name: str) -> tuple[str, str]:
    """Return `(kafka_key, json_value)` using the key field specified in `contracts/kafka-topics.yaml`."""
    key_field = topic(topic_name)["key"]
    key_val = record.get(key_field)
    if key_val is None:
        raise KeyError(f"Record missing Kafka key field {key_field!r} for topic {topic_name}")
    return str(key_val), json.dumps(record, allow_nan=False, separators=(",", ":"))


def _decode_bytes(val) -> str | None:
    if val is None:
        return None
    if isinstance(val, (bytes, bytearray)):
        return bytes(val).decode("utf-8", errors="replace")
    return str(val)


def decode_source_row(row) -> tuple[str | None, str, str, int | None, int | None]:
    """Extract `(key, raw_value, source_topic, partition, offset)` from a Flink Table-API Row."""
    if hasattr(row, "record_value"):
        raw_key = row.record_key
        raw_val = row.record_value
        src_topic = row.source_topic
        src_part = row.source_partition
        src_offset = row.source_offset
    else:
        raw_key, raw_val, src_topic, src_part, src_offset = row[0], row[1], row[2], row[3], row[4]

    key_str = _decode_bytes(raw_key)
    val_str = _decode_bytes(raw_val) or ""
    topic_str = str(src_topic) if src_topic else "raw.trades.unknown.v1"
    part_int = int(src_part) if src_part is not None else None
    offset_int = int(src_offset) if src_offset is not None else None
    return key_str, val_str, topic_str, part_int, offset_int


def _build_kafka_source_stream(table_env, options: dict[str, str]):
    from pyflink.table import DataTypes, Schema, TableDescriptor

    schema = (
        Schema.new_builder()
        .column("record_key", DataTypes.BYTES())
        .column("record_value", DataTypes.BYTES())
        .column_by_metadata("source_topic", DataTypes.STRING(), "topic", True)
        .column_by_metadata("source_partition", DataTypes.INT(), "partition", True)
        .column_by_metadata("source_offset", DataTypes.BIGINT(), "offset", True)
        .build()
    )
    descriptor = TableDescriptor.for_connector("kafka").schema(schema)
    for k, v in options.items():
        descriptor.option(k, v)
    return table_env.to_data_stream(table_env.from_descriptor(descriptor.build()))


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

    topic(CANONICAL_TRADES_TOPIC)
    topic(DLQ_TOPIC)
    if with_eth:
        topic(RAW_ETH_TOPIC)
        topic(CANONICAL_ONCHAIN_TOPIC)

    from pyflink.common import Duration, Row, Time, Types, WatermarkStrategy
    from pyflink.common.watermark_strategy import TimestampAssigner
    from pyflink.datastream import (
        KeyedProcessFunction,
        OutputTag,
        ProcessFunction,
        RuntimeContext,
        StreamExecutionEnvironment,
    )
    from pyflink.datastream.state import MapStateDescriptor, StateTtlConfig, ValueStateDescriptor
    from pyflink.table import DataTypes, Schema, StreamTableEnvironment, TableDescriptor

    env = StreamExecutionEnvironment.get_execution_environment()
    par = parallelism or int(cfg.get("flink", {}).get("parallelism", 1))
    if par > 0:
        env.set_parallelism(par)

    ckpt_ms = int(cfg.get("flink", {}).get("checkpoint_interval_seconds", 30)) * 1000
    env.enable_checkpointing(ckpt_ms)

    table_env = StreamTableEnvironment.create(env)
    watermark_s = int(cfg.get("detector", {}).get("watermark_seconds", 5))
    dlq_tag = OutputTag("dlq-normalizer", Types.STRING())

    class AdaptProcessFunction(ProcessFunction):
        def __init__(self) -> None:
            self._metrics: FlinkNormalizerMetrics | None = None
            self._seq_gaps: EnvelopeSeqGapTracker | None = None

        def open(self, runtime_context: RuntimeContext) -> None:
            self._metrics = FlinkNormalizerMetrics(runtime_context.get_metric_group())
            self._seq_gaps = EnvelopeSeqGapTracker()

        def process_element(self, row, ctx: ProcessFunction.Context):  # type: ignore[override]
            key_str, raw_val, src_topic, src_part, src_offset = decode_source_row(row)
            if self._seq_gaps is not None and self._metrics is not None:
                try:
                    env_obj = json.loads(raw_val)
                    if (
                        isinstance(env_obj, dict)
                        and isinstance(env_obj.get("source"), str)
                        and isinstance(env_obj.get("conn_id"), str)
                        and isinstance(env_obj.get("seq"), int)
                    ):
                        gap = self._seq_gaps.observe(
                            env_obj["source"], env_obj["conn_id"], env_obj["seq"]
                        )
                        if gap > 0:
                            self._metrics.inc_gap(env_obj["source"], gap)
                except Exception:  # noqa: BLE001
                    pass
            trades, dlqs = process_raw_record(
                raw_val,
                source_topic=src_topic,
                partition=src_part,
                offset=src_offset,
                key=key_str,
            )
            for d in dlqs:
                if self._metrics is not None:
                    self._metrics.inc_dlq(d["error_type"])
                yield dlq_tag, json.dumps(d, separators=(",", ":"))
            for t in trades:
                yield json.dumps(t, separators=(",", ":"))

    class EventIdDedupFunction(KeyedProcessFunction):
        def __init__(self) -> None:
            self._seen_state = None
            self._metrics: FlinkNormalizerMetrics | None = None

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
            self._metrics = FlinkNormalizerMetrics(runtime_context.get_metric_group())

        def process_element(self, value: str, ctx: KeyedProcessFunction.Context):  # type: ignore[override]
            assert self._seen_state is not None
            trade = json.loads(value)
            exchange = trade["exchange"]
            if self._seen_state.value():
                if self._metrics is not None:
                    self._metrics.inc_duplicate(exchange)
                return
            self._seen_state.update(True)
            if self._metrics is not None:
                self._metrics.inc_records(exchange)
                lag_ms = (int(trade["ingest_ts_us"]) - int(trade["event_ts_us"])) // 1000
                self._metrics.observe_ingest_lag_ms(lag_ms)
            yield value

    class TradeTimestampAssigner(TimestampAssigner):
        def extract_timestamp(self, value: str, record_timestamp: int) -> int:
            try:
                return int(json.loads(value)["event_ts_us"]) // 1000
            except Exception:  # noqa: BLE001
                return record_timestamp

    trade_source_opts = kafka_source_options(
        cfg,
        topic_pattern=RAW_TRADES_TOPIC_PATTERN,
        group_id="cg-normalizer",
        from_beginning=from_beginning,
    )
    raw_stream = _build_kafka_source_stream(table_env, trade_source_opts)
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

    row_type = Types.ROW_NAMED(["record_key", "record_value"], [Types.STRING(), Types.STRING()])
    sink_schema = (
        Schema.new_builder()
        .column("record_key", DataTypes.STRING())
        .column("record_value", DataTypes.STRING())
        .build()
    )
    statements = table_env.create_statement_set()

    def _add_kafka_sink(json_stream, topic_name: str) -> None:
        sink_opts = kafka_sink_options(cfg, topic_name)
        desc = TableDescriptor.for_connector("kafka").schema(sink_schema)
        for k, v in sink_opts.items():
            desc.option(k, v)
        keyed_rows = json_stream.map(
            lambda s, tgt=topic_name: Row(*encode_kafka_record(json.loads(s), tgt)),
            output_type=row_type,
        )
        statements.add_insert(desc.build(), table_env.from_data_stream(keyed_rows))

    _add_kafka_sink(deduped, CANONICAL_TRADES_TOPIC)

    if with_eth:
        req_conf = int(cfg.get("ethereum", {}).get("confirmations", 12))

        class OnchainKeyedProcessFunction(KeyedProcessFunction):
            def __init__(self) -> None:
                self._head_state = None
                self._pending_state = None
                self._block_ts_state = None
                self._seen_state = None
                self._metrics: FlinkNormalizerMetrics | None = None

            def open(self, runtime_context: RuntimeContext) -> None:
                self._head_state = runtime_context.get_state(
                    ValueStateDescriptor("eth_head_block", Types.LONG())
                )
                self._pending_state = runtime_context.get_map_state(
                    MapStateDescriptor("eth_pending_transfers", Types.STRING(), Types.STRING())
                )
                self._block_ts_state = runtime_context.get_map_state(
                    MapStateDescriptor("eth_block_timestamps", Types.LONG(), Types.LONG())
                )
                seen_ttl = (
                    StateTtlConfig.new_builder(Time.minutes(ONCHAIN_DEDUP_TTL_MINUTES))
                    .set_update_type(StateTtlConfig.UpdateType.OnCreateAndWrite)
                    .set_state_visibility(StateTtlConfig.StateVisibility.NeverReturnExpired)
                    .build()
                )
                seen_desc = MapStateDescriptor("eth_seen_keys", Types.STRING(), Types.BOOLEAN())
                seen_desc.enable_time_to_live(seen_ttl)
                self._seen_state = runtime_context.get_map_state(seen_desc)
                self._metrics = FlinkNormalizerMetrics(runtime_context.get_metric_group())

            def process_element(self, row, ctx: KeyedProcessFunction.Context):  # type: ignore[override]
                assert self._head_state is not None
                assert self._pending_state is not None
                assert self._block_ts_state is not None
                assert self._seen_state is not None

                key_str, raw_val, src_topic, src_part, src_offset = decode_source_row(row)
                head_block = self._head_state.value()
                block_ts_map = {int(k): int(v) for k, v in self._block_ts_state.items()}

                transfers, dlqs, new_head, head_ts_us = normalize_onchain_envelope(
                    raw_val,
                    source_topic=src_topic,
                    partition=src_part,
                    offset=src_offset,
                    key=key_str,
                    head_block_number=head_block,
                    block_timestamps=block_ts_map,
                    required_confirmations=req_conf,
                )

                for d in dlqs:
                    if self._metrics is not None:
                        self._metrics.inc_dlq(d["error_type"])
                    yield dlq_tag, json.dumps(d, separators=(",", ":"))

                promoted: list[dict] = []
                if new_head is not None:
                    if head_ts_us is not None:
                        self._block_ts_state.put(new_head, head_ts_us)
                        block_ts_map[new_head] = head_ts_us
                    if head_block is None or new_head > head_block:
                        self._head_state.update(new_head)
                        head_block = new_head
                    cutoff = head_block - MAX_BLOCK_TS_CACHE
                    for blk in [b for b in block_ts_map if b < cutoff]:
                        self._block_ts_state.remove(blk)

                    pending_map = {
                        eid: json.loads(raw_tr) for eid, raw_tr in self._pending_state.items()
                    }
                    promoted = promote_confirmed_transfers(
                        pending_map,
                        head_block,
                        req_conf,
                        block_ts_map,
                    )
                    for tr in promoted:
                        self._pending_state.remove(tr["event_id"])

                for tr in [*transfers, *promoted]:
                    if tr["status"] == "pending":
                        self._pending_state.put(
                            tr["event_id"], json.dumps(tr, separators=(",", ":"))
                        )
                    else:
                        self._pending_state.remove(tr["event_id"])

                    dkey = onchain_dedup_key(tr)
                    if self._seen_state.contains(dkey):
                        if self._metrics is not None:
                            self._metrics.inc_duplicate("eth_rpc")
                        continue
                    self._seen_state.put(dkey, True)
                    if self._metrics is not None:
                        self._metrics.inc_records("eth_rpc")
                    yield json.dumps(tr, separators=(",", ":"))

        eth_source_opts = kafka_source_options(
            cfg,
            topic_name=RAW_ETH_TOPIC,
            group_id="cg-normalizer-eth",
            from_beginning=from_beginning,
        )
        eth_raw = _build_kafka_source_stream(table_env, eth_source_opts)
        eth_adapted = eth_raw.key_by(lambda _r: "eth", key_type=Types.STRING()).process(
            OnchainKeyedProcessFunction(), output_type=Types.STRING()
        )
        dlq_stream = dlq_stream.union(eth_adapted.get_side_output(dlq_tag))
        _add_kafka_sink(eth_adapted, CANONICAL_ONCHAIN_TOPIC)

    _add_kafka_sink(dlq_stream, DLQ_TOPIC)
    statements.attach_as_datastream()

    log.info(
        f"executing PyFlink normalizer bootstrap={cfg['kafka']['bootstrap_servers']} "
        f"parallelism={par} with_eth={with_eth}"
    )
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
