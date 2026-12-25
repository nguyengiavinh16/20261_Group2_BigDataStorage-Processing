"""MLS-08 package validation and CLI integration; all market features here are synthetic."""

import csv
import hashlib
import json
from copy import deepcopy

import pandas as pd
import pytest

from cg_ml.evaluation.events import REQUIRED_COLUMNS, load_events
from cg_ml.training import check_data, dataset_links, train
from cryptoguard_common.contracts import validate
from cryptoguard_common.timeutil import iso_to_us, us_to_iso

DAY = 86_400_000_000
MINUTE = 60_000_000
T0 = iso_to_us("2020-11-01T12:00:00Z")
BUDGET = {"max_symbols": 10, "max_days_history": 7}


def package_rows(n_days=1):
    events, links = [], []
    for offset in range(n_days):
        ts = T0 + offset * DAY
        day = us_to_iso(ts)[:10]
        events.append(
            dict(
                event_id=f"ABC-BTC:binance:{ts}",
                symbol="ABC-BTC",
                exchange="binance",
                quote="BTC",
                start_ts_us=str(ts),
                has_trade_data="true",
            )
        )
        for kind, native, suffix in (
            ("trades", "ABCBTC", f"trades/ABCBTC/ABCBTC-trades-{day}.zip"),
            ("klines_1m", "BTCUSDT", f"klines/BTCUSDT/1m/BTCUSDT-1m-{day}.zip"),
        ):
            links.append(
                dict(
                    dataset=kind,
                    native_symbol=native,
                    day=day,
                    url=f"https://example.test/{suffix}",
                )
            )
    return events, links


def write_package(directory, events, links):
    directory.mkdir()
    for name, columns, rows in (
        (dataset_links.GROUND_TRUTH, REQUIRED_COLUMNS, events),
        (dataset_links.URL_MANIFEST, dataset_links.URL_COLUMNS, links),
    ):
        with (directory / name).open("w", newline="") as handle:
            writer = csv.DictWriter(handle, fieldnames=columns)
            writer.writeheader()
            writer.writerows(rows)


def feature_rows(events):
    rows = []
    for event in events:
        for minute in range(-20, 41):
            ts = int(event["start_ts_us"]) + minute * MINUTE
            pump = 0 <= minute <= 2
            record = dict(
                schema_version="1.0",
                symbol=event["symbol"],
                exchange="binance",
                window_seconds=60,
                window_start_ts_us=ts,
                window_end_ts_us=ts + MINUTE,
                computed_at_ts_us=ts + MINUTE,
                is_complete=True,
                trade_count=500 if pump else 10,
                volume_base=10.0,
                volume_usd=10000.0 if pump else 10.0,
                baseline_volume_usd=10.0,
                volume_z=30.0 if pump else 0.0,
                price_change_pct=20.0 if pump else 0.0,
                taker_buy_ratio=0.9 if pump else 0.5,
                open=1.0,
                high=1.2 if pump else 1.0,
                low=1.0,
                close=1.2 if pump else 1.0,
                vwap=1.1 if pump else 1.0,
            )
            validate(record, "symbol_features_1m.v1")
            rows.append({**record, "source": "binance_vision"})  # Gold = v1 + source (BAT-15)
    return pd.DataFrame(rows)


def test_package_summary_does_not_treat_urls_as_downloaded_data(tmp_path):
    events, links = package_rows(3)
    directory = tmp_path / "links"
    write_package(directory, events, links)
    path, summary = dataset_links.load_package(directory, {"data_budget": BUDGET})
    assert path == directory / "ground_truth.csv"
    assert (summary["events"], summary["symbols"]) == (3, 1)
    assert summary["files"] == {"trades": 3, "klines_1m": 3}
    assert summary["downloaded_data_verified"] is False
    assert summary["download_budget"]["within_budget"] is True
    assert (
        summary["sources"]["ground_truth.csv"]["sha256"]
        == hashlib.sha256(path.read_bytes()).hexdigest()
    )
    # Accepting BTC quotes for training must not change the replay protocol.
    assert not load_events(path).events


@pytest.mark.parametrize(
    ("case", "error"),
    [
        ("duplicate_event", "duplicate event_id"),
        ("timestamp_ms", "microseconds"),
        ("quote", "quote must match"),
        ("duplicate_file", "duplicate file"),
        ("missing_trades", "missing event-day trades"),
        ("missing_price", "missing BTCUSDT price"),
        ("bad_url_day", "URL does not match"),
        ("bad_boolean", "invalid has_trade_data"),
    ],
)
def test_invalid_package_has_actionable_errors(case, error):
    events, links = deepcopy(package_rows())
    if case == "duplicate_event":
        events.append(events[0])
    elif case == "timestamp_ms":
        events[0]["start_ts_us"] = str(T0 // 1000)
    elif case == "quote":
        events[0]["quote"] = "USDT"
    elif case == "duplicate_file":
        links.append(links[0])
    elif case == "missing_trades":
        links = links[1:]
    elif case == "missing_price":
        links = links[:1]
    elif case == "bad_url_day":
        links[0]["day"] = "2020-11-02"
    elif case == "bad_boolean":
        events[0]["has_trade_data"] = "unknown"
    with pytest.raises(ValueError, match=error):
        dataset_links.inspect_rows(events, links, BUDGET)


def test_manifest_reports_configured_budget_without_downloading():
    events, links = package_rows(8)
    summary = dataset_links.inspect_rows(events, links, {"max_symbols": 0, "max_days_history": 7})
    assert summary["download_budget"] == {
        "limits": {"max_symbols": 0, "max_days_history": 7},
        "within_budget": False,
        "violations": ["1 trade symbols > max_symbols=0", "ABCBTC: 8 days > max_days_history=7"],
    }


def test_package_ground_truth_with_bom_and_padded_cells_loads_for_training(tmp_path):
    events, links = package_rows()
    events[0] = {k: f" {v} " for k, v in events[0].items()}
    directory = tmp_path / "links"
    write_package(directory, events, links)
    path = directory / dataset_links.GROUND_TRUTH
    path.write_text("\ufeff" + path.read_text())
    dataset_links.load_package(directory, {"data_budget": BUDGET})
    selected = train.load_event_set(path, usd_symbols=frozenset({"ABC-BTC"}))
    assert len(selected.events) == 1
    assert selected.events[0].symbol == "ABC-BTC"


@pytest.mark.parametrize("body", ["event_id\nx\n", "event_id,symbol\nx\n", "event_id,symbol\n"])
def test_csv_rejects_missing_columns_malformed_rows_and_empty_files(tmp_path, body):
    path = tmp_path / "ground_truth.csv"
    path.write_text(body)
    with pytest.raises(ValueError):
        dataset_links.read_csv(path, ("event_id", "symbol"))


def test_check_and_train_use_btc_package_with_gold_features(tmp_path, monkeypatch, capsys):
    pytest.importorskip("xgboost")
    events, links = package_rows(7)
    directory = tmp_path / "links"
    write_package(directory, events, links)
    features = tmp_path / "gold_features.parquet"
    feature_rows(events[:6]).to_parquet(features, index=False)
    args = ["--features", str(features), "--dataset-dir", str(directory)]
    assert check_data.main(args) == 0
    stdout = capsys.readouterr().out
    assert "events accepted through USD-converted volume (non-USD quote): 7" in stdout
    assert "events with at least one labelled window: 6" in stdout
    assert "NOT been verified" in stdout

    monkeypatch.setattr(train, "git_info", lambda: {"commit": "test", "dirty": False})
    report_path = tmp_path / "training.json"
    train.main([*args, "--no-mlflow", "--out", str(report_path)])
    report = json.loads(report_path.read_text())
    assert report["dataset_package"]["events"] == 7
    assert len(report["events_via_usd_conversion"]) == 7
    assert report["events_rejected"] == [[events[-1]["event_id"], "no_feature_rows"]]
    assert set(report["results"]) == {
        "xgboost",
        "random_forest",
        "logistic_regression",
        "isolation_forest",
        "pump-v1",
    }
    splits = report["splits"]
    assert splits["train"]["events"] == [r["event_id"] for r in events[:3]]
    assert splits["val"]["events"] == [events[3]["event_id"]]
    assert splits["test"]["events"] == [r["event_id"] for r in events[4:6]]
    assert report["conclusive"] is False


def test_check_data_rejects_missing_baselines_even_with_three_event_days(tmp_path, capsys):
    events, links = package_rows(3)
    directory = tmp_path / "links"
    write_package(directory, events, links)
    features = tmp_path / "features.parquet"
    feature_rows(events).assign(volume_z=float("nan")).to_parquet(features, index=False)
    assert check_data.main(["--features", str(features), "--dataset-dir", str(directory)]) == 1
    assert "Gold baselines missing" in capsys.readouterr().out


def test_events_and_dataset_dir_are_mutually_exclusive(tmp_path):
    with pytest.raises(SystemExit) as exc:
        train.main(["--features", "x", "--events", "y", "--dataset-dir", str(tmp_path)])
    assert exc.value.code == 2
