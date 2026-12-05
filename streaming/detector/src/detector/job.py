"""PyFlink job: canonical.trades.v1 → features.symbol_1m.v1 + alerts.v1 + dlq.detector.v1 (DET-04)."""

from __future__ import annotations

import argparse
import json
from typing import Any

from cryptoguard_common.config import load_config
from cryptoguard_common.contracts import replay_topic, topic as check_topic
from cryptoguard_common.log import get_logger
from cryptoguard_common.metrics import start_metrics_server
from cryptoguard_common.timeutil import now_us
from detector.engine import DetectorEngine


def build_dlq_from_error(
    raw_json: str,
    *,
    error_type: str,
    message: str,
    source_topic: str,
) -> dict[str, Any]:
    return {
        "schema_version": "1.0",
        "error_type": error_type,
        "error_message": message[:2000],
        "source_topic": source_topic,
        "source_partition": None,
        "source_offset": None,
        "source_key": None,
        "raw_value": raw_json[:65536],
        "detected_at_ts_us": now_us(),
        "detected_by": "detector.flink",
    }


def build_and_execute_flink_job(
    *,
    mode: str = "live",
    from_beginning: bool = False,
    parallelism: int | None = None,
    metrics_port: int = 9100,
) -> None:
    log = get_logger("detector.flink")
    cfg = load_config()
    start_metrics_server(metrics_port)

    prefix = cfg["replay"]["topic_prefix"]
    in_topic = replay_topic("canonical.trades.v1", prefix) if mode == "replay" else "canonical.trades.v1"
    feat_topic = (
        replay_topic("features.symbol_1m.v1", prefix)
        if mode == "replay"
        else "features.symbol_1m.v1"
    )
    alert_topic = replay_topic("alerts.v1", prefix) if mode == "replay" else "alerts.v1"
    dlq_topic = "dlq.detector.v1"
    for t in (in_topic, feat_topic, alert_topic, dlq_topic):
        check_topic(t)

    bootstrap = cfg["kafka"]["bootstrap_servers"]
    watermark_seconds = int(cfg.get("detector", {}).get("watermark_seconds", 5))
    checkpoint_ms = int(cfg.get("flink", {}).get("checkpoint_interval_ms", 30_000))

    from pyflink.common import Duration, SimpleStringSchema, Types, WatermarkStrategy
    from pyflink.common.watermark_strategy import TimestampAssigner
    from pyflink.datastream import KeyedProcessFunction, OutputTag, RuntimeContext, StreamExecutionEnvironment
    from pyflink.datastream.connectors.kafka import KafkaOffsetsInitializer, KafkaSource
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
        .set_topics(in_topic)
        .set_group_id(f"cg-detector-{mode}")
        .set_starting_offsets(offsets)
        .set_value_only_deserializer(SimpleStringSchema())
        .build()
    )

    alert_tag = OutputTag("alerts-out", Types.STRING())
    dlq_tag = OutputTag("dlq-out", Types.STRING())

    class TradeTsAssigner(TimestampAssigner):
        def extract_timestamp(self, value: str, record_timestamp: int) -> int:
            try:
                return int(json.loads(value)["event_ts_us"]) // 1_000
            except Exception:  # noqa: BLE001
                return record_timestamp

    class DetectorKeyedProcess(KeyedProcessFunction):
        def __init__(self) -> None:
            self._engine: DetectorEngine | None = None

        def open(self, runtime_context: RuntimeContext) -> None:
            self._engine = DetectorEngine(cfg=cfg, use_external_services=(mode == "live"))

        def process_element(self, value: str, ctx: KeyedProcessFunction.Context):  # type: ignore[override]
            assert self._engine is not None
            try:
                trade = json.loads(value)
                outputs = self._engine.process_trade(trade)
            except Exception as exc:  # noqa: BLE001
                dlq = build_dlq_from_error(
                    value, error_type="SCHEMA_VIOLATION", message=str(exc), source_topic=in_topic
                )
                yield dlq_tag, json.dumps(dlq, separators=(",", ":"))
                return

            for kind, payload in outputs:
                encoded = json.dumps(payload, separators=(",", ":"))
                if kind == "features":
                    yield encoded
                elif kind == "alert":
                    yield alert_tag, encoded
                elif kind == "late":
                    dlq = build_dlq_from_error(
                        encoded, error_type="LATE_EVENT", message="late trade", source_topic=in_topic
                    )
                    yield dlq_tag, json.dumps(dlq, separators=(",", ":"))

    raw_stream = env.from_source(
        kafka_source,
        WatermarkStrategy.for_bounded_out_of_orderness(Duration.of_seconds(watermark_seconds))
        .with_timestamp_assigner(TradeTsAssigner()),
        "kafka-canonical-trades",
    )

    # Key by canonical symbol so CrossVenueRule observes all exchanges for the same coin in one slot.
    features_stream = (
        raw_stream.key_by(lambda s: json.loads(s).get("symbol", "UNKNOWN"), key_type=Types.STRING())
        .process(DetectorKeyedProcess(), output_type=Types.STRING())
        .name("detector-engine")
    )
    alerts_stream = features_stream.get_side_output(alert_tag)
    dlq_stream = features_stream.get_side_output(dlq_tag)

    feat_rows = features_stream.map(
        lambda s: (json.loads(s)["symbol"], s),
        output_type=Types.ROW_NAMED(["msg_key", "msg_val"], [Types.STRING(), Types.STRING()]),
    )
    alert_rows = alerts_stream.map(
        lambda s: (json.loads(s)["case_id"], s),
        output_type=Types.ROW_NAMED(["msg_key", "msg_val"], [Types.STRING(), Types.STRING()]),
    )
    dlq_rows = dlq_stream.map(
        lambda s: (json.loads(s)["source_topic"], s),
        output_type=Types.ROW_NAMED(["msg_key", "msg_val"], [Types.STRING(), Types.STRING()]),
    )

    t_env = StreamTableEnvironment.create(env)
    for tbl, topic_name in (
        ("features_sink", feat_topic),
        ("alerts_sink", alert_topic),
        ("dlq_sink", dlq_topic),
    ):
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
    stmt_set.add_insert("features_sink", t_env.from_data_stream(feat_rows, schema))
    stmt_set.add_insert("alerts_sink", t_env.from_data_stream(alert_rows, schema))
    stmt_set.add_insert("dlq_sink", t_env.from_data_stream(dlq_rows, schema))
    log.info("submitting detector Flink job mode=%s bootstrap=%s", mode, bootstrap)
    stmt_set.execute().wait()


def main() -> None:
    parser = argparse.ArgumentParser(description="CryptoGuard PyFlink Detector (DET-04)")
    parser.add_argument("--mode", choices=["live", "replay"], default="live")
    parser.add_argument("--from-beginning", action="store_true")
    parser.add_argument("--parallelism", type=int, default=None)
    parser.add_argument("--metrics-port", type=int, default=9100)
    args = parser.parse_args()
    build_and_execute_flink_job(
        mode=args.mode,
        from_beginning=args.from_beginning,
        parallelism=args.parallelism,
        metrics_port=args.metrics_port,
    )


if __name__ == "__main__":
    main()
