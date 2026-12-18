"""Daily: archive OFAC SDN.XML, the darklist and the pump dataset in Bronze → silver.labels, gold.pump_cases (BAT-06).

Logic lives in cg_batch.labels / cg_batch.jobs.labels (unit-tested); this file only wires Airflow tasks.
- OFAC publishes no listing date per address, so a daily snapshot is the only way to date labels
  (valid_from = first snapshot listing it, valid_to = first one without it; docs/source-notes.md §3).
- A snapshot is filed under the day it was downloaded (UTC). Re-running an old interval downloads nothing for
  OFAC/darklist (cg_batch.labels.snapshot_day) and rebuilds the labels from the snapshots up to that day.
- Bronze is immutable: one object per day (OFAC ~30 MB, darklist ~0.1 MB) or per git commit (pump ~37 KB);
  an existing key is skipped (cg_batch.bronze.transfer_url).
- The Spark job rebuilds the labels of every source from all snapshots, so re-runs are idempotent.
"""

from datetime import datetime, timedelta, timezone

from airflow.decorators import dag, task


@dag(
    dag_id="labels_refresh",
    schedule="@daily",
    start_date=datetime(2026, 11, 1),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=10)},
    tags=["cryptoguard", "labels", "R4"],
)
def labels_refresh():
    @task(multiple_outputs=True)
    def snapshot_date(ds: str | None = None, data_interval_end=None) -> dict:
        """day = newest snapshot the labels job may use; download = False on a re-run of an old interval."""
        from cg_batch import labels

        today = datetime.now(timezone.utc).date().isoformat()
        day = labels.snapshot_day(data_interval_end.date().isoformat(), today)
        return {"day": day or ds, "download": day is not None}

    @task
    def plan(day: str, download: bool) -> list[dict]:
        """(url, key) of today's snapshots; the pump dataset is pinned to its current git commit."""
        import urllib.request

        from cg_batch import labels
        from cg_batch.bronze import USER_AGENT
        from cg_batch.sources.darklist import DARKLIST_URL
        from cg_batch.sources.ofac import SDN_XML_URL
        from cryptoguard_common.config import load_config

        cfg = load_config()
        req = urllib.request.Request(
            f"https://api.github.com/repos/{labels.PUMP_REPO}/commits/master",
            headers={"Accept": "application/vnd.github.sha", "User-Agent": USER_AGENT},
        )
        with urllib.request.urlopen(req, timeout=30) as resp:
            sha = resp.read().decode().strip()
        pump = {
            "url": labels.pump_snapshot_url(sha),
            "key": labels.snapshot_key(cfg, "pump_dataset", sha),
        }
        if not download:
            print(
                f"re-run of {day}: no OFAC/darklist download, the sources only serve today's list"
            )
            return [pump]
        return [
            {"url": SDN_XML_URL, "key": labels.snapshot_key(cfg, "ofac", day)},
            {"url": DARKLIST_URL, "key": labels.snapshot_key(cfg, "darklist", day)},
            pump,
        ]

    @task
    def snapshot(item: dict) -> dict:
        from cg_batch.bronze import transfer_url
        from cg_batch.storage import s3_client
        from cryptoguard_common.config import load_config

        cfg = load_config()
        result = transfer_url(item["url"], item["key"], s3_client(cfg), cfg["storage"]["bucket"])
        print(result)
        return result

    @task
    def silver_labels(results: list[dict], day: str, run_id: str | None = None) -> None:
        """Run cg_batch.jobs.labels as a SparkApplication and wait for it."""
        import os

        from cg_batch import spark_k8s
        from cryptoguard_common.config import load_config

        print([(r["key"], r["status"]) for r in results])
        job = "labels"
        manifest = spark_k8s.spark_application(
            name=spark_k8s.app_name(job, run_id or ""),
            job=job,
            args=["--date", day],
            env=spark_k8s.job_env(os.environ),
            **spark_k8s.resources(load_config()),
        )
        spark_k8s.submit_and_wait(manifest)

    snap = snapshot_date()
    silver_labels(snapshot.expand(item=plan(snap["day"], snap["download"])), snap["day"])


labels_refresh()
