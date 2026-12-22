"""R5 collector path. The Silver/Gold join must work even on the same UTC day."""

import json

import pytest

pd = pytest.importorskip("pandas")
pytest.importorskip("pyarrow")

from cg_ml.training import check_data, export_gold, train  # noqa: E402
from cg_ml.training.provenance import recover_local  # noqa: E402

M = 60_000_000


def test_source_is_per_exchange_symbol_minute_and_preserves_existing(tmp_path):
    t = tmp_path / "trades.parquet"
    cols = ["symbol", "exchange", "event_ts_us", "source"]
    pd.DataFrame(
        [
            ("BTC-USDT", "binance", M - 1, "live"),
            ("BTC-USDT", "binance", M, "binance_vision"),
            ("ETH-USDT", "binance", 0, "binance_vision"),
            ("BTC-USDT", "okx", 0, "live"),
        ],
        columns=cols,
    ).to_parquet(t)
    f = pd.DataFrame(
        [
            ("BTC-USDT", "binance", 0, 1, None),
            ("BTC-USDT", "binance", M, 1, None),
            ("BTC-USDT", "ALL", 0, 2, None),
            ("ETH-USDT", "binance", 0, 1, None),
            ("ETH-USDT", "okx", M, 1, "live"),
        ],
        columns=["symbol", "exchange", "window_start_ts_us", "trade_count", "source"],
    ).assign(window_seconds=60)
    out = recover_local(f, t)
    assert out.source.tolist() == ["live", "binance_vision", "live", "binance_vision", "live"]
    pd.testing.assert_frame_equal(recover_local(out, tmp_path / "absent"), out)


@pytest.mark.parametrize(
    "sources,n", [(["live", "binance_vision"], 2), (["other"], 1), (["live"], 2), ([None], 1)]
)
def test_unknown_mixed_or_partial_minute_is_never_a_label(tmp_path, sources, n):
    f = pd.DataFrame(
        [
            {
                "symbol": "A-USDT",
                "exchange": "binance",
                "window_start_ts_us": 0,
                "trade_count": n,
                "window_seconds": 60,
            }
        ]
    )
    path = tmp_path / "trades.parquet"
    pd.DataFrame(
        {"source": sources, "symbol": "A-USDT", "exchange": "binance", "event_ts_us": 0}
    ).to_parquet(path)
    with pytest.raises(ValueError, match="unresolved"):
        recover_local(f, path)


def test_file_export_live_only_and_short_holdout(tmp_path):
    pytest.importorskip("sklearn")
    from ml.tests.test_training import synthetic

    frame, _ = synthetic(1)
    frame = frame.iloc[:40].copy()
    frame["volume_z"] = None
    frame["baseline_volume_usd"] = None
    frame["trade_count"] = 1
    (tmp_path / "gold").mkdir()
    (tmp_path / "silver").mkdir()
    frame.to_parquet(tmp_path / "gold/symbol_features_1m.parquet", index=False)
    pd.DataFrame({"pump_id": ["historical"]}).to_parquet(tmp_path / "gold/pump_cases.parquet")
    trades = frame[["symbol", "exchange", "window_start_ts_us"]].rename(
        columns={"window_start_ts_us": "event_ts_us"}
    )
    trades["source"] = ["binance_vision"] * 10 + ["live"] * 30
    trades.to_parquet(tmp_path / "silver/trades.parquet")
    out = tmp_path / "result"
    export_gold.main(["--data-dir", str(tmp_path), "--source", "live", "--out-dir", str(out)])
    path = out / "gold_features.parquet"
    assert len(pd.read_parquet(path)) == 30
    args = ["--features", str(path)]
    assert check_data.main(args) == 0
    assert check_data.main([*args, "--split-mode", "event_time"]) == 1
    train.main([*args, "--no-mlflow", "--out", str(out / "live.json")])
    report = json.loads((out / "live.json").read_text())
    assert report["train_rows"] == 24 and report["test_rows"] == 6
    assert report["train_last_utc"] < report["test_first_utc"]
    assert not report["conclusive"] and not report["promoted"]
    assert "volume_z" not in report["feature_columns"]
    scores = pd.read_csv(out / "live.scores.csv")
    assert scores.window_start_ts_us.tolist() == frame.window_start_ts_us.tail(6).tolist()
    assert scores.anomaly_score.notna().all()


def test_untagged_input_does_not_use_filename_or_date(tmp_path):
    from ml.tests.test_training import synthetic

    frame, _ = synthetic(1)
    path = tmp_path / "renamed.parquet"
    frame.to_parquet(path)
    assert check_data.main(["--features", str(path), "--source", "live"]) == 1
    assert check_data.main(["--features", str(path), "--events", "unused.csv"]) == 1


def test_supervised_run_excludes_live_before_dedup():
    from cg_ml.evaluation.events import EventSet
    from cryptoguard_common.config import load_config
    from ml.tests.test_training import synthetic

    frame, events = synthetic(3)
    frame["source"] = "live"
    with pytest.raises(ValueError, match="no complete"):
        train.run(frame, EventSet(events, []), rule=load_config()["detector"]["pump_rule"])
