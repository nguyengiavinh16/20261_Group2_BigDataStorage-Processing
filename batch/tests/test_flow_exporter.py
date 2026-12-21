from prometheus_client import CollectorRegistry, generate_latest

from cg_batch.tools import flow_exporter
from cg_batch.tools.flow_exporter import FlowCollector, app_job, table_state


def test_table_state_reads_the_current_snapshot():
    meta = {
        "current-snapshot-id": 2,
        "snapshots": [
            {
                "snapshot-id": 1,
                "timestamp-ms": 1_000,
                "summary": {"total-records": "5", "added-records": "5"},
            },
            {
                "snapshot-id": 2,
                "timestamp-ms": 61_000,
                "summary": {"total-records": "9", "added-records": "4"},
            },
        ],
    }
    assert table_state(meta) == {"rows": 9, "commit_ts": 61.0, "added": 4, "snapshots": 2}
    assert table_state({"current-snapshot-id": -1}) == {
        "rows": 0,
        "commit_ts": None,
        "added": 0,
        "snapshots": 0,
    }


def test_app_job_prefers_the_label():
    assert (
        app_job({"metadata": {"name": "cg-gold-x-1a2b", "labels": {"cg/job": "gold-x"}}})
        == "gold-x"
    )
    assert (
        app_job({"metadata": {"name": "cg-stream-trades"}}) == "stream-trades"
    )  # manifest without the label


def test_a_failing_source_is_reported_and_the_others_still_export(monkeypatch):
    monkeypatch.setattr(FlowCollector, "__init__", lambda self: None)
    c = FlowCollector()

    def kafka():
        m = flow_exporter.CounterMetricFamily("cg_kafka_topic_messages", "x", labels=["topic"])
        m.add_metric(["canonical.trades.v1"], 42)
        yield m

    def broken():
        raise ConnectionError("no route")
        yield

    c.kafka, c.spark, c.airflow, c.iceberg = kafka, broken, broken, broken
    reg = CollectorRegistry()
    reg.register(c)
    text = generate_latest(reg).decode()
    assert 'cg_kafka_topic_messages_total{topic="canonical.trades.v1"} 42.0' in text
    assert 'cg_flow_source_up{source="kafka"} 1.0' in text
    assert 'cg_flow_source_up{source="iceberg"} 0.0' in text
