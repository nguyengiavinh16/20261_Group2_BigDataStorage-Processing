"""Prometheus exporter for the R4 data flows; Grafana draws them (batch/k8s/monitoring/, docs: batch/STREAMING.md).

    python -m cg_batch.tools.flow_exporter [--port 9109]      # in the cluster: batch/k8s/monitoring/flow-exporter.yaml

Every scrape reads, read-only:
- Kafka: high watermark summed over partitions → cg_kafka_topic_messages_total (rate() = messages/s).
- Spark Operator: SparkApplications in cg-batch → cg_spark_application_info{app, spark_job, state}.
- Airflow metadata DB: last run per DAG → cg_airflow_dag_last_run{dag_id, state}, end time, paused.
- Iceberg JDBC catalog + current metadata JSON on MinIO → rows, last commit time, rows added, snapshots.
A source that fails reports cg_flow_source_up{source}=0; the others still export.
"""

import argparse
import json
import logging
import time

from prometheus_client import start_http_server
from prometheus_client.core import REGISTRY, CounterMetricFamily, GaugeMetricFamily

from cryptoguard_common.config import load_config
from cryptoguard_common.contracts import topic_registry
from cryptoguard_common.log import get_logger, log_kv

log = get_logger("cg_batch.tools.flow_exporter")
SPARK_NAMESPACE = "cg-batch"


def table_state(metadata: dict) -> dict:
    """Iceberg metadata JSON → rows, last commit (epoch s, None if never written), rows added by it, snapshots."""
    snaps = {s["snapshot-id"]: s for s in metadata.get("snapshots", [])}
    snap = snaps.get(metadata.get("current-snapshot-id"))
    if snap is None:
        return {"rows": 0, "commit_ts": None, "added": 0, "snapshots": 0}
    summary = snap.get("summary", {})
    return {
        "rows": int(summary.get("total-records", 0)),
        "commit_ts": snap["timestamp-ms"] / 1000,
        "added": int(summary.get("added-records", 0)),
        "snapshots": len(snaps),
    }


def app_job(app: dict) -> str:
    """Job name of a SparkApplication: its cg/job label (spark_k8s), else the name without the cg- prefix."""
    meta = app["metadata"]
    return meta.get("labels", {}).get("cg/job") or meta["name"].removeprefix("cg-")


class FlowCollector:
    def __init__(self, cfg: dict):
        from cg_batch.storage import s3_client

        self.cfg, self.s3 = cfg, s3_client(cfg)
        self.topics = [t["name"] for t in topic_registry()["topics"]]
        self.meta_cache: dict[
            str, dict
        ] = {}  # metadata_location → table_state; Iceberg files never change

    def _sql(self, db: str, sql: str) -> list[tuple]:
        import psycopg2

        pg = self.cfg["postgres"]
        with psycopg2.connect(host=pg["host"], port=pg["port"], user=pg["user"], password=pg.get("password", ""),
                              dbname=db, connect_timeout=5) as conn, conn.cursor() as cur:  # fmt: skip
            cur.execute(sql)
            return cur.fetchall()

    def kafka(self):
        from confluent_kafka import Consumer, TopicPartition

        c = Consumer(
            {
                "bootstrap.servers": self.cfg["kafka"]["bootstrap_servers"],
                "group.id": "cg-flow-exporter",
            }
        )
        try:
            meta = c.list_topics(timeout=5)
            m = CounterMetricFamily(
                "cg_kafka_topic_messages", "Messages ever written to the topic", labels=["topic"]
            )
            for t in self.topics:
                if t in meta.topics:
                    parts = meta.topics[t].partitions
                    m.add_metric(
                        [t],
                        sum(
                            c.get_watermark_offsets(TopicPartition(t, p), timeout=5)[1]
                            for p in parts
                        ),
                    )
            yield m
        finally:
            c.close()

    def spark(self):
        from kubernetes import client, config

        config.load_incluster_config()
        items = client.CustomObjectsApi().list_namespaced_custom_object(
            "sparkoperator.k8s.io", "v1beta2", SPARK_NAMESPACE, "sparkapplications"
        )["items"]
        m = GaugeMetricFamily(
            "cg_spark_application_info",
            "SparkApplication and its state",
            labels=["app", "spark_job", "state"],  # not "job": Prometheus sets that label itself
        )
        for a in items:
            st = a.get("status", {}).get("applicationState", {}).get("state") or "SUBMITTED"
            m.add_metric([a["metadata"]["name"], app_job(a), st], 1)
        yield m

    def airflow(self):
        rows = self._sql(
            "airflow",
            "SELECT DISTINCT ON (d.dag_id) d.dag_id, d.is_paused, r.state, extract(epoch FROM r.end_date) "
            "FROM dag d LEFT JOIN dag_run r ON r.dag_id = d.dag_id "
            "ORDER BY d.dag_id, r.end_date DESC NULLS FIRST",  # a running run has no end yet: it comes first
        )
        last = GaugeMetricFamily(
            "cg_airflow_dag_last_run", "State of the latest run per DAG", labels=["dag_id", "state"]
        )
        end = GaugeMetricFamily(
            "cg_airflow_dag_last_run_end_timestamp_seconds",
            "End of the latest run",
            labels=["dag_id"],
        )
        paused = GaugeMetricFamily(
            "cg_airflow_dag_paused", "1 when the DAG is paused", labels=["dag_id"]
        )
        for dag_id, is_paused, state, end_s in rows:
            last.add_metric([dag_id, state or "none"], 1)
            paused.add_metric([dag_id], int(bool(is_paused)))
            if end_s is not None:
                end.add_metric([dag_id], float(end_s))
        yield from (last, end, paused)

    def iceberg(self):
        rows = self._sql(
            self.cfg["iceberg"]["jdbc_db"],
            "SELECT table_namespace || '.' || table_name, metadata_location FROM iceberg_tables ORDER BY 1",
        )
        fams = {
            "rows": GaugeMetricFamily(
                "cg_iceberg_table_rows", "Rows in the current snapshot", labels=["table"]
            ),
            "commit_ts": GaugeMetricFamily(
                "cg_iceberg_table_last_commit_timestamp_seconds",
                "Time of the current snapshot",
                labels=["table"],
            ),
            "added": GaugeMetricFamily(
                "cg_iceberg_table_last_commit_added_rows",
                "Rows the last commit added",
                labels=["table"],
            ),
            "snapshots": GaugeMetricFamily(
                "cg_iceberg_table_snapshots", "Snapshots kept", labels=["table"]
            ),
        }
        cache = {}
        for table, location in rows:
            if location not in self.meta_cache:
                bucket, key = location.split("://", 1)[1].split("/", 1)
                self.meta_cache[location] = table_state(
                    json.loads(self.s3.get_object(Bucket=bucket, Key=key)["Body"].read())
                )
            cache[location] = st = self.meta_cache[location]
            for name, fam in fams.items():
                if st[name] is not None:
                    fam.add_metric([table], st[name])
        self.meta_cache = cache  # drop locations no table points to any more
        yield from fams.values()

    def collect(self):
        up = GaugeMetricFamily(
            "cg_flow_source_up", "1 when the exporter could read the source", labels=["source"]
        )
        for name in ("kafka", "spark", "airflow", "iceberg"):
            try:
                families = list(getattr(self, name)())
            except Exception as exc:  # one dead source must not hide the others
                log_kv(
                    log,
                    logging.WARNING,
                    "source failed",
                    source=name,
                    error=f"{type(exc).__name__}: {exc}"[:300],
                )
                up.add_metric([name], 0)
                continue
            up.add_metric([name], 1)
            yield from families
        yield up


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--port", type=int, default=9109)
    args = parser.parse_args()
    REGISTRY.register(FlowCollector(load_config()))
    start_http_server(args.port)
    log_kv(log, logging.INFO, "flow exporter listening", port=args.port)
    while True:
        time.sleep(3600)


if __name__ == "__main__":
    main()
