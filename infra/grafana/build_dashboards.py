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


WIDE = {"table", "logs", "text"}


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
            w, h = (6, 4) if p["type"] == "stat" else (24, 8) if p["type"] in WIDE else (12, 8)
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
                desc="Detector target: p95 < 10 s in live mode",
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
                "Running jobs (1 = running, 0 = stopped or failed)",
                [
                    (
                        'max by (cg_component) (flink_jobmanager_numRunningJobs{cg_namespace="cg-stream"})',
                        "{{cg_component}}",
                    )
                ],
                desc="Alert cg-flink-job-down fires when the detector or normalizer stays at 0 for 2 minutes.",
            ),
            ts(
                "TaskManager direct memory used",
                [
                    (
                        'max by (cg_component) (flink_taskmanager_Status_JVM_Memory_Direct_MemoryUsed{cg_namespace="cg-stream"})',
                        "{{cg_component}}",
                    )
                ],
                unit="bytes",
                desc="Off-heap buffers (network, Python worker exchange). A steady climb ends in "
                "'OutOfMemoryError: Direct buffer memory'; raise taskmanager.memory.task.off-heap.size.",
            ),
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


# ---------------------------------------------------------------- Operations (ADR-0013)
# Logs (Loki), Airflow and MLflow (read-only Postgres role grafana_ro) next to the metrics: the one
# dashboard to open first. The UIs that change things (Airflow, MLflow, MinIO, Flink) stay, linked below.
LOKI = {"type": "loki", "uid": "loki"}
AIRFLOW_DB = {"type": "grafana-postgresql-datasource", "uid": "airflow-db"}
MLFLOW_DB = {"type": "grafana-postgresql-datasource", "uid": "mlflow-db"}
CG_LOGS = '{namespace=~"cg-.*"}'
ERRORS = r'|~ "(?i)(error|exception|traceback|fatal)"'


def sql(datasource: dict, raw: str, fmt: str = "table") -> dict:
    return {
        "datasource": datasource,
        "refId": "A",
        "rawQuery": True,
        "editorMode": "code",
        "format": fmt,
        "rawSql": raw,
    }


def sql_table(title: str, datasource: dict, raw: str, desc: str = "") -> dict:
    return {
        "type": "table",
        "title": title,
        "description": desc,
        "datasource": datasource,
        "targets": [sql(datasource, raw)],
        "options": {"showHeader": True},
    }


def sql_stat(title: str, datasource: dict, raw: str, thresholds, desc: str = "") -> dict:
    panel = stat(title, "", thresholds=thresholds, desc=desc)
    panel["datasource"] = datasource
    panel["targets"] = [sql(datasource, raw)]
    return panel


def logs(title: str, expr: str, desc: str = "") -> dict:
    return {
        "type": "logs",
        "title": title,
        "description": desc,
        "datasource": LOKI,
        "targets": [{"datasource": LOKI, "refId": "A", "expr": expr}],
        "options": {"showTime": True, "wrapLogMessage": True, "sortOrder": "Descending"},
    }


LINKS = """Grafana shows the state. To **act**, open the tool (through the SSH tunnel, docs/vps-setup.md):

| Do | Open |
|---|---|
| run or clear a DAG | Airflow `http://localhost:30808` |
| compare runs, promote a model | MLflow `http://localhost:30500` |
| browse Bronze/Silver/Gold files | MinIO console `http://localhost:30901` |
| alerts and cases (product) | terminal `http://localhost:30800/terminal/` |
| a Flink job graph, backpressure | `kubectl -n cg-stream port-forward svc/cg-detector-rest 1808N:8081` (N = role number) |
| every log line | dashboard *CryptoGuard · Logs* (one view per flow), or Explore → Loki |
"""


def operations() -> dict:
    runs_24h = "start_date > now() - interval '24 hours'"
    return dashboard(
        "cg-ops",
        "CryptoGuard · Operations (start here)",
        [
            row("Now"),
            sql_stat(
                "Failed DAG runs (24h)",
                AIRFLOW_DB,
                f"SELECT count(*) FROM dag_run WHERE state = 'failed' AND {runs_24h}",
                [(None, "green"), (1, "red")],
            ),
            sql_stat(
                "Running DAG runs",
                AIRFLOW_DB,
                "SELECT count(*) FROM dag_run WHERE state = 'running'",
                [(None, "green")],
            ),
            stat(
                "Pods not ready",
                f'sum(kube_pod_status_ready{{condition="false",{NS}}} * on (namespace, pod) '
                'group_left () (kube_pod_status_phase{phase="Running"} == 1)) or vector(0)',
                thresholds=[(None, "green"), (1, "red")],
            ),
            stat(
                "Error log lines (15m)",
                "",
                thresholds=[(None, "green"), (1, "orange"), (100, "red")],
                desc="Lines matching error/exception/traceback/fatal in cg-* pods",
            )
            | {
                "datasource": LOKI,
                "targets": [
                    {
                        "datasource": LOKI,
                        "refId": "A",
                        "expr": f"sum(count_over_time({CG_LOGS} {ERRORS} [15m])) or vector(0)",
                        "queryType": "instant",
                    }
                ],
            },
            row("Logs"),
            {
                **ts("Log lines/s by namespace", []),
                "datasource": LOKI,
                "targets": [
                    {
                        "datasource": LOKI,
                        "refId": "A",
                        "expr": f"sum by (namespace) (rate({CG_LOGS} [1m]))",
                        "legendFormat": "{{namespace}}",
                    }
                ],
            },
            {
                **ts("Error lines/s by app", []),
                "datasource": LOKI,
                "targets": [
                    {
                        "datasource": LOKI,
                        "refId": "A",
                        "expr": f"sum by (namespace, app) (rate({CG_LOGS} {ERRORS} [5m]))",
                        "legendFormat": "{{namespace}}/{{app}}",
                    }
                ],
            },
            logs("Latest errors in cg-* pods", f"{CG_LOGS} {ERRORS}"),
            row("Airflow (batch, retraining)"),
            sql_table(
                "Latest DAG runs",
                AIRFLOW_DB,
                "SELECT dag_id, run_id, state, start_date, end_date, end_date - start_date AS duration "
                "FROM dag_run ORDER BY start_date DESC NULLS LAST LIMIT 20",
            ),
            sql_table(
                "Failed tasks (24h)",
                AIRFLOW_DB,
                "SELECT dag_id, task_id, run_id, try_number, start_date, end_date FROM task_instance "
                f"WHERE state = 'failed' AND {runs_24h} ORDER BY start_date DESC LIMIT 20",
            ),
            row("MLflow (models)"),
            sql_table(
                "Latest training runs",
                MLFLOW_DB,
                "SELECT e.name AS experiment, r.name AS run, r.status, to_timestamp(r.start_time / 1000) AS started, "
                "max(m.value) FILTER (WHERE m.key = 'pr_auc') AS pr_auc, "
                "max(m.value) FILTER (WHERE m.key = 'event_recall') AS event_recall, "
                "max(m.value) FILTER (WHERE m.key = 'false_alerts_per_day') AS false_alerts_per_day "
                "FROM runs r JOIN experiments e ON e.experiment_id = r.experiment_id "
                "LEFT JOIN latest_metrics m ON m.run_uuid = r.run_uuid "
                "WHERE r.lifecycle_stage = 'active' GROUP BY 1, 2, 3, 4 ORDER BY started DESC LIMIT 20",
                desc="Metric keys logged by cg_ml.mllib.registry (R5)",
            ),
            sql_table(
                "Model aliases (champion / challenger)",
                MLFLOW_DB,
                "SELECT name AS model, alias, version FROM registered_model_aliases ORDER BY name, alias",
            ),
            row("Where to act"),
            {"type": "text", "title": "Tools", "options": {"mode": "markdown", "content": LINKS}},
        ],
        ["operations"],
    )


# One saved view per flow, the Grafana equivalent of `kubectl logs -f` (Loki keeps 72 h, also for dead pods).
# Pods are matched by name: Flink, Spark and the operators do not all set the same labels.
LOG_FILTER = " |~ `(?i)${search:regex}`"
LOG_FLOWS = [
    (
        "Ingest",
        [
            ("Collector · Binance", 'namespace="cg-ingest", pod=~"collector-binance-.+"'),
            ("Collector · OKX", 'namespace="cg-ingest", pod=~"collector-okx-.+"'),
            ("Collector · Ethereum", 'namespace="cg-ingest", pod=~"collector-eth-.+"'),
            ("Bronze archiver", 'namespace="cg-ingest", pod=~"bronze-archiver-.+"'),
        ],
    ),
    (
        "Stream processing (Flink)",
        [
            (
                "Normalizer (JobManager + TaskManager)",
                'namespace="cg-stream", pod=~"cg-normalizer-.+"',
            ),
            (
                "Detector (JobManager + TaskManager)",
                'namespace="cg-stream", pod=~"cg-detector-(taskmanager-.+|[0-9a-f]+-[0-9a-z]+)"',
            ),
            ("Detector replay", 'namespace="cg-stream", pod=~"cg-detector-replay-.+"'),
        ],
    ),
    (
        "Lakehouse (Spark, Airflow)",
        [
            (
                "Streaming lakehouse · cg-stream-trades",
                'namespace="cg-batch", pod=~"cg-stream-trades-.+"',
            ),
            (
                "Batch Spark jobs (DAG runs)",
                'namespace="cg-batch", pod=~"cg-(bronze|data-quality|gold|labels|maintenance|train|apply).+"',
            ),
            ("Airflow scheduler", 'namespace="cg-batch", pod=~"airflow-scheduler-.+"'),
            ("MLflow", 'namespace="cg-batch", pod=~"cg-mlflow-.+"'),
        ],
    ),
    (
        "Serving",
        [
            ("API", 'namespace="cg-serving", pod=~"cg-api-.+"'),
            ("Sinks (live + replay)", 'namespace="cg-serving", pod=~"cg-sink-.+"'),
        ],
    ),
]


def logs_dashboard() -> dict:
    panels: list[dict] = [
        row("Any pod (pick a namespace and a pod above)"),
        logs("Selected pod", '{namespace="$namespace", pod=~"$pod"}' + LOG_FILTER),
        row("Errors"),
        logs(
            "Errors in every cg-* pod",
            f'{{{NS}}} |~ "(?i)(error|exception|traceback|oomkilled)"' + LOG_FILTER,
        ),
    ]
    for section, flows in LOG_FLOWS:
        panels.append(row(section))
        panels += [logs(title, "{" + selector + "}" + LOG_FILTER) for title, selector in flows]
    d = dashboard("cg-logs", "CryptoGuard · Logs", panels, ["logs"])
    d["refresh"] = "10s"
    d["time"] = {"from": "now-30m", "to": "now"}
    d["description"] = (
        "Saved log views per flow (Loki, 72 h). Type in Filter to keep matching lines only."
    )
    d["templating"]["list"] = [
        {
            "name": "search",
            "label": "Filter (text, case-insensitive)",
            "type": "textbox",
            "query": "",
            "current": {"text": "", "value": ""},
            "hide": 0,
        },
        {
            "name": "namespace",
            "label": "Namespace",
            "type": "query",
            "datasource": LOKI,
            "query": 'label_values({namespace=~"cg-.*"}, namespace)',
            "refresh": 2,
            "current": {"text": "cg-stream", "value": "cg-stream"},
            "hide": 0,
        },
        {
            "name": "pod",
            "label": "Pod",
            "type": "query",
            "datasource": LOKI,
            "query": 'label_values({namespace="$namespace"}, pod)',
            "refresh": 2,
            "includeAll": True,
            "allValue": ".+",
            "current": {"text": "All", "value": "$__all"},
            "hide": 0,
        },
    ]
    return d


DASHBOARDS = {
    "cg-platform.json": platform,
    "cg-kafka.json": kafka,
    "cg-pipeline.json": pipeline,
    "cg-ops.json": operations,
    "cg-logs.json": logs_dashboard,
}


def main() -> None:
    OUT.mkdir(parents=True, exist_ok=True)
    for name, build in DASHBOARDS.items():
        (OUT / name).write_text(
            json.dumps(build(), indent=2) + "\n", encoding="utf-8", newline="\n"
        )
        print(f"wrote infra/grafana/dashboards/{name}")


if __name__ == "__main__":
    main()
