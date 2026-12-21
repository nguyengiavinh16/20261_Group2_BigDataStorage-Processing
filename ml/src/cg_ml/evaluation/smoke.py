"""Verify attached-data R5 flow through the sink and HTTP API without external services."""

import argparse
import json
import statistics
import time
from pathlib import Path

from fastapi.testclient import TestClient

from cg_serving.local_demo import create_app
from cryptoguard_common.contracts import validate


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--data-dir", type=Path, default=Path("data"))
    parser.add_argument(
        "--out", type=Path, default=Path("ml/reports/attached-data/local-verification.json")
    )
    args = parser.parse_args(argv)
    app = create_app(args.data_dir)
    try:
        with TestClient(app) as client:
            query = {"mode": "replay", "replay_run_id": "r5-attached-gold-v1"}
            alerts = client.get("/alerts", params=query).json()["items"]
            for alert in alerts:
                validate(alert, "alert.v1")
            assert not client.get("/alerts").json()["items"], "replay leaked into live"
            cases = client.get("/cases", params=query).json()["items"]
            paths = [
                "/alerts",
                "/cases",
                "/market/summary",
                "/data-quality",
                "/metrics",
                "/docs",
                "/ui/api.js",
            ]
            if cases:
                paths.append("/cases/" + cases[0]["case_id"])
            wallet = app.state.offline_db.wallet_risk.find_one()
            wallet_path = "/wallets/" + wallet["address"] + "/risk"
            validate(client.get(wallet_path).json(), "wallet_risk.v1")
            paths.append(wallet_path)
            status = {path: client.get(path, params=query).status_code for path in paths}
            assert all(code == 200 for code in status.values()), status
            latencies = {}
            benchmark_paths = ["/alerts", wallet_path]
            if cases:
                benchmark_paths.append("/cases/" + cases[0]["case_id"])
            for path in benchmark_paths:
                times = []
                for _ in range(30):
                    start = time.perf_counter()
                    assert client.get(path, params=query).status_code == 200
                    times.append((time.perf_counter() - start) * 1000)
                latencies[path] = {
                    "requests": len(times),
                    "p95_ms": statistics.quantiles(times, n=20)[18],
                }
            report = {
                "environment": "FastAPI TestClient + mongomock, attached R4 Gold export",
                "kind_kafka_mongo_sla_verified": False,
                "sink": app.state.offline_counts,
                "collections": {
                    name: app.state.offline_db[name].count_documents({})
                    for name in app.state.offline_db.list_collection_names()
                },
                "http_status": status,
                "latencies": latencies,
                "contract_validation": "alert.v1 and wallet_risk.v1 passed",
                "live_replay_isolated": True,
            }
            args.out.parent.mkdir(parents=True, exist_ok=True)
            args.out.write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
            print(json.dumps(report, ensure_ascii=False))
    finally:
        app.dependency_overrides.clear()


if __name__ == "__main__":
    main()
