import json

import pytest

from cg_ml.evaluation.run import main

MIN = 60_000_000
T0 = 1_794_812_400_000_000


def _events_csv(path):
    path.write_text(
        "event_id,symbol,exchange,quote,start_ts_us,has_trade_data\n"
        f"e1,ABC-USDT,binance,USDT,{T0},true\n"
        f"e2,XYZ-USDT,binance,USDC,{T0 + 5 * 60 * MIN},true\n"
        f"e3,OLD-USDT,binance,BTC,{T0},true\n",
        encoding="utf-8",
    )


def _alerts_jsonl(path):
    rows = [
        {
            "alert_id": "a1",
            "symbol": "ABC-USDT",
            "exchange": "binance",
            "alert_type": "PUMP_SUSPECTED",
            "risk_score": 0.93,
            "window_start_ts_us": T0 + MIN,
            "window_end_ts_us": T0 + 2 * MIN,
            "rule_version": "pump-v1",
            "model_version": None,
            "replay_run_id": "run-42",
        },
        {
            "alert_id": "a2",
            "symbol": "XYZ-USDT",
            "exchange": "binance",
            "alert_type": "PUMP_SUSPECTED",
            "risk_score": 0.8,
            "window_start_ts_us": T0 + 5 * 60 * MIN,
            "window_end_ts_us": T0 + 6 * 60 * MIN,
            "rule_version": "pump-v1",
            "model_version": None,
            "replay_run_id": "run-99",  # other run: must be filtered out with --run-id
        },
    ]
    path.write_text("\n".join(json.dumps(r) for r in rows) + "\n", encoding="utf-8")


def test_cli_writes_json_and_markdown_for_one_run(tmp_path):
    events = tmp_path / "events.csv"
    alerts = tmp_path / "alerts.jsonl"
    out = tmp_path / "out"
    _events_csv(events)
    _alerts_jsonl(alerts)

    main(
        [
            "--events",
            str(events),
            "--alerts-file",
            str(alerts),
            "--run-id",
            "run-42",
            "--days-covered",
            "3",
            "--out-dir",
            str(out),
            "--no-mlflow",
        ]
    )

    report = json.loads((out / "run-42.json").read_text(encoding="utf-8"))
    assert report["run_id"] == "run-42"
    assert [e["event_id"] for e in report["events_used"]] == ["e1", "e2"]
    assert report["events_rejected"][0]["reason"] == "quote_not_usd:BTC"
    v1 = report["versions"]["pump-v1"]
    assert v1["detected_events"] == 1 and v1["recall"] == 0.5
    md = (out / "run-42.md").read_text(encoding="utf-8")
    assert "replay run `run-42`" in md


def test_cli_refuses_mixed_runs_without_run_id(tmp_path):
    import pytest

    from cg_ml.evaluation.report import ReplayRunError

    events = tmp_path / "events.csv"
    alerts = tmp_path / "alerts.jsonl"
    _events_csv(events)
    _alerts_jsonl(alerts)
    with pytest.raises(ReplayRunError):
        main(
            [
                "--events",
                str(events),
                "--alerts-file",
                str(alerts),
                "--days-covered",
                "3",
                "--out-dir",
                str(tmp_path / "o"),
                "--no-mlflow",
            ]
        )


def test_evaluation_mlflow_receipt_names_a_persisted_run(tmp_path, monkeypatch):
    mlflow = pytest.importorskip("mlflow")
    from cryptoguard_common.config import load_config

    events, alerts, out = tmp_path / "events.csv", tmp_path / "alerts.jsonl", tmp_path / "out"
    _events_csv(events)
    _alerts_jsonl(alerts)
    uri = f"sqlite:///{tmp_path}/tracking.db"
    old_uri = mlflow.get_tracking_uri()
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("CG_MLFLOW__TRACKING_URI", uri)
    try:
        main(
            [
                "--events",
                str(events),
                "--alerts-file",
                str(alerts),
                "--run-id",
                "run-42",
                "--days-covered",
                "3",
                "--out-dir",
                str(out),
            ]
        )
        receipt = json.loads((out / "run-42.tracking.json").read_text())
        assert receipt["status"] == "logged"
        client = mlflow.MlflowClient(tracking_uri=uri)
        saved = client.get_run(receipt["mlflow_run_id"])
        assert saved.info.status == "FINISHED"
        assert saved.data.params["replay_run_id"] == "run-42"
        assert saved.data.tags["evaluation_scope"] == "strict_usd_replay"
        assert saved.data.metrics["pump-v1/recall"] == 0.5
        assert {a.path for a in client.list_artifacts(saved.info.run_id)} == {
            "run-42.md",
            "run-42.json",
        }
        assert saved.info.experiment_id == receipt["experiment_id"]
        assert load_config()["mlflow"]["tracking_uri"] == uri
    finally:
        mlflow.set_tracking_uri(old_uri)


@pytest.mark.parametrize("days", ["nan", "inf", "0", "-1"])
def test_invalid_coverage_is_rejected_before_reading_inputs(days):
    with pytest.raises(SystemExit) as exc:
        main(["--events", "missing.csv", "--alerts-file", "missing.jsonl", "--days-covered", days])
    assert exc.value.code == 2
