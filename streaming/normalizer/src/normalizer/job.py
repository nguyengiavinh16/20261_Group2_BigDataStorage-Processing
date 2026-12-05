"""PyFlink job: raw.trades.*.v1 → canonical.trades.v1 + dlq.normalizer.v1 (ING-06)."""

from __future__ import annotations

import argparse
import json

from cryptoguard_common.config import load_config
from cryptoguard_common.contracts import topic as check_topic
from cryptoguard_common.log import get_logger
from cryptoguard_common.metrics import start_metrics_server
from normalizer.normalize import normalize_envelope

RAW_TRADES_TOPIC_PATTERN = r"raw\.trades\..*\.v1"
DEDUP_TTL_MINUTES = 10


def parse_and_adapt_raw_json(
    raw_json: str,
    *,
    source_topic: str = "raw.trades.binance.v1",
) -> tuple[list[dict], list[dict]]:
    """Pure wrapper around normalize_envelope for PyFlink Map/Process functions and unit tests."""
    return normalize_envelope(raw_json, source_topic=source_topic)


def build_and_execute_flink_job(
    *,
    from_beginning: bool = False,
    parallelism: int | None = None,
    metrics_port: int = 9100,
) -> None:
    log = get_logger("normalizer.flink")
    cfg = load_config()
    start_metrics_server(metrics_port)

    canonical_topic = "canonical.trades.v1"
    dlq_topic = "dlq.normalizer.v1"
    check_topic(canonical_topic)
    check_topic(dlq_topic)

    bootstrap = cfg["kafka"]["bootstrap_servers"]
    watermark_seconds = int(cfg.get("detector", {}).get("watermark_seconds", 5))
    checkpoint_ms = int(cfg.get("flink", {}).get("checkpoint_interval_ms", 30_000))

    from pyflink.common import Duration, SimpleStringSchema, Time, Types, WatermarkStrategy
    from pyflink.common.watermark_strategy import TimestampAssigner
    from pyflink.datastream import (
        KeyedProcessFunction,
        OutputTag,
        ProcessFunction,
        RuntimeContext,
        StreamExecutionEnvironment,
    )
    from pyflink.datastream.connectors.kafka import KafkaOffsetsInitializer, KafkaSource
    from pyflink.datastream.state import StateTtlConfig, ValueStateDescriptor
    from pyflink.table import DataTypes, Schema, StreamTableEnvironment

    env = StreamExecutionEnvironment.get_execution_environment()
    if parallelism is not None and parallelism > 0:
        env.set_parallelism(parallelism)
    env.enable_checkpointing(checkpoint_ms)

    offsets = (
        KafkaOffsetsInitializer.earliest() if from_beginning else KafkaOffsetsInitializer.latest()
    )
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
            source_topic = "raw.trades.unknown.v1"
            try:
                obj = json.loads(value)
                if isinstance(obj, dict) and obj.get("source"):
                    source_topic = f"raw.trades.{obj['source']}.v1"
            except Exception:  # noqa: BLE001
                pass
            trades, dlqs = parse_and_adapt_raw_json(value, source_topic=source_topic)
            for dlq in dlqs:
                yield dlq_tag, json.dumps(dlq, separators=(",", ":"))
            for trade in trades:
                yield json.dumps(trade, separators=(",", ":"))

    class EventIdDedupFunction(KeyedProcessFunction):
        def __init__(self) -> None:
            self._seen = None

        def open(self, runtime_context: RuntimeContext) -> None:
            ttl_cfg = (
                StateTtlConfig.new_builder(Time.minutes(DEDUP_TTL_MINUTES))
                .set_update_type(StateTtlConfig.UpdateType.OnCreateAndWrite)
                .set_state_visibility(StateTtlConfig.StateVisibility.NeverReturnExpired)
                .build()
            )
            desc = ValueStateDescriptor("seen_event_id", Types.BOOLEAN())
            desc.enable_time_to_live(ttl_cfg)
            self._seen = runtime_context.get_state(desc)

        def process_element(self, value: str, ctx: KeyedProcessFunction.Context):  # type: ignore[override]
            assert self._seen is not None
            if self._seen.value():
                return
            self._seen.update(True)
            yield value

    class TradeTimestampAssigner(TimestampAssigner):
        def extract_timestamp(self, value: str, record_timestamp: int) -> int:
            try:
                return int(json.loads(value)["event_ts_us"]) // 1_000
            except Exception:  # noqa: BLE001
                return record_timestamp

    raw_stream = env.from_source(kafka_source, WatermarkStrategy.no_watermarks(), "kafka-raw-trades")
    adapted = raw_stream.process(AdaptProcessFunction(), output_type=Types.STRING()).name("adapt-raw")
    dlq_stream = adapted.get_side_output(dlq_tag)
    deduped = (
        adapted.key_by(lambda s: json.loads(s)["event_id"], key_type=Types.STRING())
        .process(EventIdDedupFunction(), output_type=Types.STRING())
        .name("dedup-event-id")
    )
    watermarked = deduped.assign_timestamps_and_watermarks(
        WatermarkStrategy.for_bounded_out_of_orderness(Duration.of_seconds(watermark_seconds))
        .with_timestamp_assigner(TradeTimestampAssigner())
    ).name("watermarks")

    keyed_rows = watermarked.map(
        lambda s: (json.loads(s)["symbol"], s),
        output_type=Types.ROW_NAMED(["msg_key", "msg_val"], [Types.STRING(), Types.STRING()]),
    )
    dlq_rows = dlq_stream.map(
        lambda s: (str(json.loads(s).get("source_topic", "unknown")), s),
        output_type=Types.ROW_NAMED(["msg_key", "msg_val"], [Types.STRING(), Types.STRING()]),
    )

    t_env = StreamTableEnvironment.create(env)
    for tbl, topic_name in (("canonical_sink", canonical_topic), ("dlq_sink", dlq_topic)):
        t_env.execute_sql(
            f"""
            CREATE TEMPORARY TABLE {tbl} (
                msg_key STRING,
                msg_val STRING
            ) WITH (
                'connector' = 'kafka',
                'topic' = '{topic_name}',
                'properties.bootstrap.servers' = '{bootstrap}',
                'key.format' = 'raw',
                'key.fields' = 'msg_key',
                'value.format' = 'raw',
                'value.fields-include' = 'EXCEPT_KEY'
            )
            """
        )

    stmt_set = t_env.create_statement_set()
    schema = Schema.new_builder().column("msg_key", DataTypes.STRING()).column("msg_val", DataTypes.STRING()).build()
    stmt_set.add_insert("canonical_sink", t_env.from_data_stream(keyed_rows, schema))
    stmt_set.add_insert("dlq_sink", t_env.from_data_stream(dlq_rows, schema))
    log.info("submitting normalizer Flink job bootstrap=%s", bootstrap)
    stmt_set.execute().wait()


def main() -> None:
    parser = argparse.ArgumentParser(description="CryptoGuard PyFlink Normalizer (ING-06)")
    parser.add_argument("--from-beginning", action="store_true")
    parser.add_argument("--parallelism", type=int, default=None)
    parser.add_argument("--metrics-port", type=int, default=9100)
    args = parser.parse_args()
    build_and_execute_flink_job(
        from_beginning=args.from_beginning,
        parallelism=args.parallelism,
        metrics_port=args.metrics_port,
    )


if __name__ == "__main__":
    main()
