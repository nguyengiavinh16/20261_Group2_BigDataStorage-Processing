"""Synthetic Bronze to O6. Only Kafka transport is stubbed, no live resources."""

import json
from contextlib import nullcontext
from types import SimpleNamespace
from zipfile import ZipFile

import pytest

from cg_batch.bronze import plan
from cg_ml.evaluation import run
from cg_ml.evaluation.btc_replay import covered_events, verify_windows
from cg_ml.evaluation.events import load_events, read_event_rows
from cg_serving.sink_logic import alert_ops, feature_ops
from cryptoguard_common.config import load_config
from cryptoguard_common.contracts import replay_topic, validate
from cryptoguard_common.replay_fx import BTC_POLICY, MINUTE_US
from cryptoguard_common.timeutil import iso_to_us
from detector.offline_replay import replay_records
from replay import binance_vision

RUN = "test-btc"
EVENT = iso_to_us("2020-11-03T16:00:00Z")
CONTROL = iso_to_us("2020-10-30T16:00:00Z")


@pytest.fixture()
def replay(tmp_path, monkeypatch):
    cfg = load_config()
    items = plan(
        cfg,
        ds="2020-11-03",
        symbols=["GTO-BTC"],
        dates=["2020-10-30", "2020-11-03"],
        replay_btc_usd=True,
    )
    for item in items:
        path = tmp_path / item.key
        path.parent.mkdir(parents=True, exist_ok=True)
        ts = iso_to_us(f"{item.day}T16:00:00Z")
        if item.dataset == "klines_1m":
            lines = [f"{ts - MINUTE_US},1,1,1,13000,1", f"{ts},1,1,1,25000,1"]
        else:
            lines = [
                f"{ts + i},{1 + i / 40},1,{1 + i / 40},{ts + i},false,true"
                for i in range(20 if ts == EVENT else 1)
            ]
        with ZipFile(path, "w") as archive:
            archive.writestr("test.csv", "\n".join(lines))

    trades = []

    def publish(topic, key, trade):
        assert topic == replay_topic("canonical.trades.v1") and key == "GTO-BTC"
        validate(trade, "canonical_trade.v1")
        assert trade["replay_run_id"] == RUN and trade["quote"] == "BTC"
        assert trade["quote_qty_usd"] == trade["quote_qty"] * 13000
        trades.append(trade)

    monkeypatch.setattr(
        binance_vision,
        "_kafka_publish",
        lambda cfg: (SimpleNamespace(flush=lambda timeout: 0), publish, [0]),
    )
    manifest = tmp_path / "manifest.json"
    binance_vision.main(
        [
            "--local-dir",
            str(tmp_path),
            "--symbol",
            "GTOBTC",
            "--date",
            "2020-11-03",
            "--date",
            "2020-10-30",
            "--speed",
            "0",
            "--run-id",
            RUN,
            "--btc-usd",
            "--manifest-out",
            str(manifest),
        ]
    )
    assert trades[0]["event_ts_us"] == CONTROL
    result = replay_records(
        {
            "trades": trades,
            "snapshots": {
                "baseline:GTO-BTC:binance:16": {
                    "mean_volume_usd": 13000,
                    "std_volume_usd": 1000,
                    "n_windows": 10,
                    "as_of_date": "2020-11-02",
                }
            },
        },
        cfg["detector"],
        RUN,
    )
    features = [f["record"] for f in result["features"]]
    alerts = [a["record"] for a in result["alerts"]]
    for row in features:
        validate(row, "symbol_features_1m.v1")
    for row in alerts:
        validate(row, "alert.v1")
    assert len(alerts) == 1 and alerts[0]["alert_type"] == "PUMP_SUSPECTED"
    return json.loads(manifest.read_text()), features, alerts


def test_btc_evaluation_is_opt_in_and_scoped_to_each_event(replay, tmp_path):
    _, features, alerts = replay
    csv_path = tmp_path / "events.csv"
    csv_path.write_text(
        "event_id,symbol,exchange,quote,start_ts_us,has_trade_data\n"
        f"hit,GTO-BTC,binance,BTC,{EVENT},true\n"
        f"other,GTO-BTC,binance,BTC,{EVENT + 120 * MINUTE_US},true\n"
    )
    assert not load_events(csv_path).events
    for name, rows in [("features", features), ("alerts", alerts)]:
        (tmp_path / name).write_text("\n".join(json.dumps(r) for r in rows))
    args = [
        "--events",
        str(csv_path),
        "--alerts-file",
        str(tmp_path / "alerts"),
        "--btc-manifest",
        str(tmp_path / "manifest.json"),
        "--features-file",
        str(tmp_path / "features"),
        "--run-id",
        RUN,
        "--version",
        "pump-v1",
        "--days-covered",
        "2",
        "--no-mlflow",
        "--out-dir",
        str(tmp_path),
    ]
    run.main(args)
    out = tmp_path / BTC_POLICY / RUN
    report = json.loads(out.with_suffix(".json").read_text(encoding="utf8"))
    assert report["params"]["usd_policy"] == BTC_POLICY
    assert report["params"]["control_days"] == {"GTO-BTC": ["2020-10-30"]}
    assert report["versions"]["pump-v1"]["recall"] == 1
    assert [e["event_id"] for e in report["events_used"]] == ["hit"]
    assert report["events_rejected"][0]["event_id"] == "other"
    assert BTC_POLICY in out.with_suffix(".md").read_text(encoding="utf8")
    (tmp_path / "alerts").write_text("")
    run.main(args)
    report = json.loads(out.with_suffix(".json").read_text(encoding="utf8"))
    assert report["versions"]["pump-v1"]["recall"] == 0
    with pytest.raises(ValueError, match="control days"):
        covered_events(
            read_event_rows(csv_path), {"GTO-BTC": {EVENT}}, before_minutes=10, after_minutes=30
        )


def test_require_full_evidence_and_consistent_run(replay):
    manifest, features, alerts = replay

    def verify(m=manifest, f=features, a=alerts):
        return verify_windows(m, f, a, run_id=RUN, native_rate="BTCUSDT", days_covered=2)

    assert verify() == {"GTO-BTC": {CONTROL, EVENT}}
    for diff in [
        {"run_id": "other"},
        {"output": "stdout"},
        {"missing_rates": 1},
        {"skipped_bad_rows": 1},
        {"delivery_errors": 1},
        {"usd_policy": "gold"},
    ]:
        with pytest.raises(ValueError):
            verify(m=manifest | diff)
    for diff in [
        {"replay_run_id": "other"},
        {"volume_usd": None},
        {"is_complete": False},
        {"volume_usd": 99.0},
        {"trade_count": 25},
    ]:
        with pytest.raises(ValueError):
            verify(f=[features[0] | diff, *features[1:]])
    with pytest.raises(ValueError):
        verify(f=features[:-1])
    with pytest.raises(ValueError, match="Duplicate BTC replay feature"):
        verify(f=[*features, features[0]])
    with pytest.raises(ValueError):
        verify(a=[alerts[0] | {"replay_run_id": "r5-attached-gold-v1"}])


def test_mongo_projection_uses_only_replay_documents(replay, monkeypatch):
    pymongo = pytest.importorskip("pymongo")
    manifest, features, alerts = replay
    cfg = load_config()
    docs = {}
    for feature in features:
        (op,) = feature_ops(feature, mode="replay")
        docs.setdefault(op.collection, []).append(op.payload)
    for alert in alerts:
        op = alert_ops(alert, mode="replay")[0]
        docs.setdefault(op.collection, []).append(op.payload | {"_stored_at_ts_us": EVENT})

    class Collection:
        def __init__(self, rows):
            self.rows = rows

        def find(self, query, projection):
            assert query == {"replay_run_id": RUN}
            return [{k: v for k, v in row.items() if projection.get(k, 1)} for row in self.rows]

    db = {name: Collection(rows) for name, rows in docs.items()}
    monkeypatch.setattr(pymongo, "MongoClient", lambda uri: nullcontext({cfg["mongo"]["db"]: db}))
    result = verify_windows(
        manifest,
        run.load_mongo(RUN, "symbol_features_replay"),
        run.load_mongo(RUN, "alerts_replay"),
        run_id=RUN,
        native_rate="BTCUSDT",
        days_covered=2,
    )
    assert result == {"GTO-BTC": {CONTROL, EVENT}}


def test_btc_cli_excludes_aggregate_copies_and_records_mlflow_outcome(
    replay, tmp_path, monkeypatch
):
    manifest, features, alerts = replay
    aggregate = alerts[0] | {"exchange": "ALL", "alert_id": "aaaaaaaa-aaaa-4aaa-aaaa-aaaaaaaaaaaa"}
    dump = alerts[0] | {
        "alert_type": "DUMP_PHASE",
        "alert_id": "bbbbbbbb-bbbb-4bbb-bbbb-bbbbbbbbbbbb",
    }
    for row in [aggregate, dump]:
        validate(row, "alert.v1")
    csv_path = tmp_path / "events.csv"
    csv_path.write_text(
        "event_id,symbol,exchange,quote,start_ts_us,has_trade_data\n"
        f"event,GTO-BTC,binance,BTC,{EVENT},true\n"
    )
    for name, rows in [("features", features), ("alerts", [*alerts, aggregate, dump])]:
        (tmp_path / f"{name}.jsonl").write_text("\n".join(json.dumps(row) for row in rows))
    args = [
        "--events",
        str(csv_path),
        "--alerts-file",
        str(tmp_path / "alerts.jsonl"),
        "--features-file",
        str(tmp_path / "features.jsonl"),
        "--btc-manifest",
        str(tmp_path / "manifest.json"),
        "--run-id",
        RUN,
        "--version",
        "pump-v1",
        "--days-covered",
        "2",
        "--out-dir",
        str(tmp_path / "out"),
    ]

    def unavailable(*args):
        raise ConnectionError("tracking down")

    monkeypatch.setattr(run, "log_to_mlflow", unavailable)
    run.main(args)
    directory = tmp_path / "out" / BTC_POLICY
    report = json.loads((directory / f"{RUN}.json").read_text())
    assert report["scope"] == "experimental_btc_replay"
    assert report["params"]["evaluation_exchange"] == "binance"
    assert report["versions"]["pump-v1"]["n_alerts_pump"] == 1
    assert report["versions"]["pump-v1"]["recall"] == 1
    assert report["evidence_counts"]["alerts"] == 3
    receipt = json.loads((directory / f"{RUN}.tracking.json").read_text())
    assert receipt["status"] == "failed" and receipt["error_type"] == "ConnectionError"
    assert "experimental_btc_replay" in (directory / f"{RUN}.md").read_text()
    run.main([*args, "--no-mlflow"])
    receipt = json.loads((directory / f"{RUN}.tracking.json").read_text())
    assert receipt["status"] == "skipped" and "error_type" not in receipt
