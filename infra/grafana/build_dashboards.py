"""Dashboards-as-code for output O8 (INF-12): writes infra/grafana/dashboards/*.json.

    python infra/grafana/build_dashboards.py          # regenerate (CI checks the JSON is up to date)
    make dashboards                                   # regenerate + load into Grafana as ConfigMaps

Component metric names come from R2/R3/R5 code (cg_<component>_*). Queries match them with
{__name__=~".*cg_..."} because the Flink Prometheus reporter may prefix user metrics; this keeps the
dashboards working whichever way a job exports them.
"""

import json
from pathlib import Path

OUT = Path(__file__).resolve().parent / "dashboards"
DS = {"type": "prometheus", "uid": "${datasource}"}


def _target(expr: str, legend: str = "", instant: bool = False) -> dict:
    return {
        "datasource": DS,
        "expr": expr,
        "legendFormat": legend,
        "refId": "A",
        "instant": instant,
    }


def ts(title: str, exprs: list[tuple[str, str]], unit: str = "short", desc: str = "") -> dict:
    targets = []
    for i, (expr, legend) in enumerate(exprs):
        t = _target(expr, legend)
        t["refId"] = chr(ord("A") + i)
        targets.append(t)
    return {
        "type": "timeseries",
        "title": title,
        "description": desc,
        "datasource": DS,
        "targets": targets,
        "fieldConfig": {
            "defaults": {"unit": unit, "custom": {"lineWidth": 1, "fillOpacity": 10}},
            "overrides": [],
        },
        "options": {
            "legend": {
                "displayMode": "table",
                "placement": "bottom",
                "calcs": ["lastNotNull", "max"],
            },
            "tooltip": {"mode": "multi"},
        },
    }


def stat(
    title: str,
    expr: str,
    unit: str = "short",
    thresholds: list[tuple[float | None, str]] | None = None,
    desc: str = "",
) -> dict:
    steps = [{"color": c, "value": v} for v, c in (thresholds or [(None, "green")])]
    return {
        "type": "stat",
        "title": title,
        "description": desc,
        "datasource": DS,
        "targets": [_target(expr, instant=True)],
        "fieldConfig": {
            "defaults": {"unit": unit, "thresholds": {"mode": "absolute", "steps": steps}},
            "overrides": [],
        },
        "options": {"reduceOptions": {"calcs": ["lastNotNull"]}, "colorMode": "background"},
    }


def table(title: str, expr: str, desc: str = "") -> dict:
    return {
        "type": "table",
        "title": title,
        "description": desc,
        "datasource": DS,
        "targets": [{**_target(expr, instant=True), "format": "table"}],
        "options": {"showHeader": True},
        "transformations": [{"id": "organize", "options": {"excludeByName": {"Time": True}}}],
    }


def row(title: str) -> dict:
    return {"type": "row", "title": title, "collapsed": False, "panels": []}


def layout(panels: list[dict]) -> list[dict]:
    """Rows span 24 columns; stats are 6 wide x 4 high; other panels 12 wide x 8 high (two per line)."""
    out, x, y, line_h = [], 0, 0, 0
    for pid, p in enumerate(panels, start=1):
        if p["type"] == "row":
            if x:
                y, x = y + line_h, 0
            p["gridPos"] = {"x": 0, "y": y, "w": 24, "h": 1}
            y, line_h = y + 1, 0
        else:
            w, h = (6, 4) if p["type"] == "stat" else (24, 8) if p["type"] == "table" else (12, 8)
            if x + w > 24:
                y, x, line_h = y + line_h, 0, 0
            p["gridPos"] = {"x": x, "y": y, "w": w, "h": h}
            x, line_h = x + w, max(line_h, h)
        p["id"] = pid
        out.append(p)
    return out


def dashboard(uid: str, title: str, panels: list[dict], tags: list[str]) -> dict:
    return {
        "uid": uid,
        "title": title,
        "tags": ["cryptoguard", *tags],
        "timezone": "browser",
        "schemaVersion": 39,
        "version": 1,
        "editable": True,
        "refresh": "30s",
        "time": {"from": "now-1h", "to": "now"},
        "templating": {
            "list": [
                {
                    "name": "datasource",
                    "label": "Datasource",
                    "type": "datasource",
                    "query": "prometheus",
                    "current": {"text": "Prometheus", "value": "prometheus"},
                    "hide": 0,
                }
            ]
        },
        "panels": layout(panels),
    }


NS = 'namespace=~"cg-.*"'


def platform() -> dict:
    return dashboard(
        "cg-platform",
        "CryptoGuard · Platform (O8)",
        [
            row("Health"),
            stat(
                "Pods not ready",
                f'sum(kube_pod_status_ready{{condition="false",{NS}}}) or vector(0)',
                thresholds=[(None, "green"), (1, "red")],
            ),
            stat(
                "Restarts (1h)",
                f"sum(increase(kube_pod_container_status_restarts_total{{{NS}}}[1h])) or vector(0)",
                thresholds=[(None, "green"), (1, "orange"), (5, "red")],
            ),
            stat(
                "Node memory available",
                "min(node_memory_MemAvailable_bytes / node_memory_MemTotal_bytes)",
                unit="percentunit",
                thresholds=[(None, "red"), (0.1, "orange"), (0.25, "green")],
            ),
            stat(
                "Scrape targets down",
                "sum(up == 0) or vector(0)",
                thresholds=[(None, "green"), (1, "red")],
            ),
            row("Resources by namespace"),
            ts(
                "CPU (cores)",
                [
                    (
                        f'sum by (namespace) (rate(container_cpu_usage_seconds_total{{{NS},container!=""}}[5m]))',
                        "{{namespace}}",
                    )
                ],
            ),
            ts(
                "Memory working set",
                [
                    (
                        f'sum by (namespace) (container_memory_working_set_bytes{{{NS},container!=""}})',
                        "{{namespace}}",
                    )
                ],
                unit="bytes",
            ),
            ts(
                "PVC usage",
                [
                    (
                        f"kubelet_volume_stats_used_bytes{{{NS}}} / kubelet_volume_stats_capacity_bytes{{{NS}}}",
                        "{{namespace}}/{{persistentvolumeclaim}}",
                    )
                ],
                unit="percentunit",
            ),
            ts(
                "Network receive",
                [
                    (
                        f"sum by (namespace) (rate(container_network_receive_bytes_total{{{NS}}}[5m]))",
                        "{{namespace}}",
                    )
                ],
                unit="Bps",
            ),
            row("Problems"),
            table(
                "Pods restarted in the last hour",
                f"sum by (namespace, pod) (increase(kube_pod_container_status_restarts_total{{{NS}}}[1h])) > 0",
            ),
        ],
        ["platform"],
    )


def kafka() -> dict:
    no_internal = 'topic!~"__.*"'
    return dashboard(
        "cg-kafka",
        "CryptoGuard · Kafka",
        [
            row("Cluster"),
            stat(
                "Brokers up",
                'count(up{namespace="cg-kafka", pod=~"cg-kafka-(dual|brokers)-.*"} == 1) or vector(0)',
                thresholds=[(None, "red"), (1, "green")],
            ),
            stat(
                "Under-replicated partitions",
                'sum({__name__=~"kafka_server_replicamanager_underreplicatedpartitions.*"}) or vector(0)',
                thresholds=[(None, "green"), (1, "red")],
            ),
            stat(
                "Topics",
                f"count(count by (topic) (kafka_topic_partitions{{{no_internal}}})) or vector(0)",
            ),
            stat(
                "Total consumer lag",
                "sum(kafka_consumergroup_lag) or vector(0)",
                thresholds=[(None, "green"), (10000, "orange"), (100000, "red")],
            ),
            row("Throughput"),
            ts(
                "Messages/s by topic",
                [
                    (
                        f"sum by (topic) (rate(kafka_topic_partition_current_offset{{{no_internal}}}[1m]))",
                        "{{topic}}",
                    )
                ],
                unit="ops",
            ),
            ts(
                "Bytes in/s (broker)",
                [
                    (
                        'sum(rate({__name__=~"kafka_server_brokertopicmetrics_bytesin.*_total"}[1m]))',
                        "bytes in",
                    )
                ],
                unit="Bps",
            ),
            row("Consumers"),
            ts(
                "Lag by consumer group",
                [("sum by (consumergroup) (kafka_consumergroup_lag)", "{{consumergroup}}")],
            ),
            ts(
                "Lag by group / topic",
                [
                    (
                        "sum by (consumergroup, topic) (kafka_consumergroup_lag)",
                        "{{consumergroup}} · {{topic}}",
                    )
                ],
            ),
        ],
        ["kafka"],
    )


def m(name: str) -> str:
    """Selector tolerant to exporter prefixes (Flink reporter) and to a missing _total suffix."""
    return f'{{__name__=~".*{name}"}}'


def pipeline() -> dict:
    return dashboard(
        "cg-pipeline",
        "CryptoGuard · Data pipeline (O8)",
        [
            row("Ingest (R2 collectors)"),
            stat(
                "Sources silent > 60 s",
                f"count((time() - max by (source) ({m('cg_collector_last_message_ts_seconds')})) > 60) or vector(0)",
                thresholds=[(None, "green"), (1, "red")],
            ),
            stat(
                "Messages/s (all sources)",
                f"sum(rate({m('cg_collector_messages_total')}[1m])) or vector(0)",
                unit="ops",
            ),
            stat(
                "Reconnects (1h)",
                f"sum(increase({m('cg_collector_reconnects_total')}[1h])) or vector(0)",
                thresholds=[(None, "green"), (5, "orange"), (20, "red")],
            ),
            stat(
                "DLQ records/s",
                f"sum(rate({m('cg_normalizer_dlq_total')}[5m])) or vector(0)",
                unit="ops",
                thresholds=[(None, "green"), (1, "orange")],
            ),
            ts(
                "Messages/s by source",
                [(f"sum by (source) (rate({m('cg_collector_messages_total')}[1m]))", "{{source}}")],
                unit="ops",
            ),
            ts(
                "Normalizer: DLQ by type and duplicates",
                [
                    (
                        f"sum by (error_type) (rate({m('cg_normalizer_dlq_total')}[5m]))",
                        "dlq {{error_type}}",
                    ),
                    (f"sum(rate({m('cg_normalizer_duplicates_total')}[5m]))", "duplicates"),
                ],
                unit="ops",
            ),
            row("Detection (R3)"),
            stat("Alerts (1h)", f"sum(increase({m('cg_detector_alerts_total')}[1h])) or vector(0)"),
            stat(
                "Latency p95 (window end → alert)",
                f"histogram_quantile(0.95, sum by (le) (rate({m('cg_detector_latency_ms_bucket')}[5m])))",
                unit="ms",
                thresholds=[(None, "green"), (5000, "orange"), (10000, "red")],
                desc="Target from team/03: p95 < 10 s in live mode",
            ),
            stat(
                "Late events (1h)",
                f"sum(increase({m('cg_detector_late_events_total')}[1h])) or vector(0)",
            ),
            stat(
                "Baseline missing (1h)",
                f"sum(increase({m('cg_detector_baseline_missing_total')}[1h])) or vector(0)",
            ),
            ts(
                "Alerts by type",
                [
                    (
                        f"sum by (alert_type) (increase({m('cg_detector_alerts_total')}[5m]))",
                        "{{alert_type}}",
                    )
                ],
            ),
            ts(
                "Detector latency percentiles",
                [
                    (
                        f"histogram_quantile(0.5, sum by (le) (rate({m('cg_detector_latency_ms_bucket')}[5m])))",
                        "p50",
                    ),
                    (
                        f"histogram_quantile(0.95, sum by (le) (rate({m('cg_detector_latency_ms_bucket')}[5m])))",
                        "p95",
                    ),
                    (
                        f"histogram_quantile(0.99, sum by (le) (rate({m('cg_detector_latency_ms_bucket')}[5m])))",
                        "p99",
                    ),
                ],
                unit="ms",
            ),
            row("Flink jobs"),
            ts(
                "Records in/s by job",
                [
                    (
                        "sum by (job_name) (flink_taskmanager_job_task_numRecordsInPerSecond)",
                        "{{job_name}}",
                    )
                ],
                unit="ops",
            ),
            ts(
                "Backpressure (ms/s, max task)",
                [
                    (
                        "max by (job_name) (flink_taskmanager_job_task_backPressuredTimeMsPerSecond)",
                        "{{job_name}}",
                    )
                ],
                unit="ms",
            ),
            ts(
                "Last checkpoint duration",
                [
                    (
                        "max by (job_name) (flink_jobmanager_job_lastCheckpointDuration)",
                        "{{job_name}}",
                    )
                ],
                unit="ms",
            ),
            ts(
                "Failed checkpoints / restarts",
                [
                    (
                        "max by (job_name) (flink_jobmanager_job_numberOfFailedCheckpoints)",
                        "failed ckpt {{job_name}}",
                    ),
                    (
                        "max by (job_name) (flink_jobmanager_job_numRestarts)",
                        "restarts {{job_name}}",
                    ),
                ],
            ),
            row("Serving (R5)"),
            ts(
                "API requests/s by route",
                [(f"sum by (route) (rate({m('cg_api_requests(_total)?')}[1m]))", "{{route}}")],
                unit="reqps",
            ),
            ts(
                "Sink messages/s by result",
                [(f"sum by (result) (rate({m('cg_sink_messages(_total)?')}[1m]))", "{{result}}")],
                unit="ops",
            ),
        ],
        ["pipeline"],
    )


DASHBOARDS = {"cg-platform.json": platform, "cg-kafka.json": kafka, "cg-pipeline.json": pipeline}


def main() -> None:
    OUT.mkdir(parents=True, exist_ok=True)
    for name, build in DASHBOARDS.items():
        (OUT / name).write_text(
            json.dumps(build(), indent=2) + "\n", encoding="utf-8", newline="\n"
        )
        print(f"wrote infra/grafana/dashboards/{name}")


if __name__ == "__main__":
    main()
