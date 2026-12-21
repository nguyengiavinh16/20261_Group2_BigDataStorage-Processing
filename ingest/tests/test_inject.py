import csv
import json
import random

import pytest

from replay.inject import LABEL_COLUMNS, PumpSpec, build, calibrate, main

MINUTE_US = 60_000_000
T0 = 1_797_300_000_000_000 - (1_797_300_000_000_000 % (60 * MINUTE_US))  # an hour boundary


def _real(hours: int = 5, per_min: int = 20, seed: int = 1) -> list[dict]:
    rng, price, out = random.Random(seed), 100.0, []
    for m in range(hours * 60):
        for k in range(per_min):
            price *= 1 + rng.gauss(0, 0.0005)
            qty = round(rng.uniform(0.5, 1.5), 6)
            tid = str(m * per_min + k)
            out.append(
                {
                    "schema_version": "1.0",
                    "event_id": f"binance:XYZUSDT:{tid}",
                    "exchange": "binance",
                    "symbol": "XYZ-USDT",
                    "base": "XYZ",
                    "quote": "USDT",
                    "native_symbol": "XYZUSDT",
                    "trade_id": tid,
                    "price": price,
                    "qty": qty,
                    "quote_qty": price * qty,
                    "quote_qty_usd": price * qty,
                    "taker_side": "buy" if rng.random() < 0.5 else "sell",
                    "event_ts_us": T0 + m * MINUTE_US + k * (MINUTE_US // per_min),
                    "ingest_ts_us": T0 + m * MINUTE_US + k * (MINUTE_US // per_min) + 100_000,
                    "replay_run_id": None,
                }
            )
    return out


def test_calibration_reflects_the_real_market():
    cal = calibrate(_real())
    assert cal.trades_per_min == pytest.approx(20)
    assert 0.5 < cal.median_qty < 1.5
    assert 0.01 <= cal.sigma_1m_pct < 1.0


def test_build_is_deterministic_labelled_and_never_live():
    real = _real()
    trades, feats, labels = build(real, run_id="syn-test", events=3, seed=7)
    again = build(real, run_id="syn-test", events=3, seed=7)
    assert (trades, feats, labels) == again
    assert len(labels) == 3 and {r["source"] for r in labels} == {"synthetic"}
    assert set(labels[0]) == set(LABEL_COLUMNS)
    starts = sorted(r["announce_ts_us"] for r in labels)
    assert all(b - a >= 60 * MINUTE_US for a, b in zip(starts, starts[1:], strict=False))
    assert {t["replay_run_id"] for t in trades} == {"syn-test"}
    assert sum(not str(t["trade_id"]).startswith("inj-") for t in trades) == len(real)
    with pytest.raises(ValueError):
        build(real, run_id="live", events=1, seed=1)


def test_pump_minutes_stand_out_and_scale_with_volatility():
    trades, feats, labels = build(_real(), run_id="syn-z", events=2, seed=3)
    by_start = {f["window_start_ts_us"]: f for f in feats}
    for label in labels:
        pump = [by_start[label["announce_ts_us"] + i * MINUTE_US] for i in range(3)]
        assert all(f["volume_z"] is not None and f["volume_z"] > 5 for f in pump)
        assert all(f["taker_buy_ratio"] > 0.6 for f in pump)
    quiet = [f for f in feats if f["window_start_ts_us"] < labels[0]["announce_ts_us"]]
    assert max(abs(f["volume_z"]) for f in quiet if f["volume_z"] is not None) < 5

    cal = calibrate(_real())
    calm = build(_real(), run_id="syn-a", events=1, seed=5, spec=PumpSpec(intensity_sigma=4))[0]
    hot = build(_real(), run_id="syn-b", events=1, seed=5, spec=PumpSpec(intensity_sigma=16))[0]

    def peak(ts):
        inj = [t["price"] for t in ts if str(t["trade_id"]).startswith("inj-")]
        return max(inj) / inj[0] - 1

    assert peak(hot) > 2 * peak(calm)
    assert peak(calm) < 4 * cal.sigma_1m_pct * 3**0.5 / 100 * 1.5


def test_too_short_history_is_refused():
    with pytest.raises(ValueError, match="free hour"):
        build(_real(hours=1), run_id="syn-s", events=3, seed=1)


def test_cli_writes_three_files(tmp_path):
    src = tmp_path / "real.jsonl"
    src.write_text("\n".join(json.dumps(t) for t in _real()), encoding="utf-8")
    out = tmp_path / "out"
    main(["--trades", str(src), "--out-dir", str(out), "--run-id", "syn-cli", "--events", "2"])
    assert sum(1 for _ in (out / "trades.jsonl").open(encoding="utf-8")) > 6000
    assert sum(1 for _ in (out / "features.jsonl").open(encoding="utf-8")) >= 300
    with (out / "labels.csv").open(encoding="utf-8") as fh:
        assert len(list(csv.DictReader(fh))) == 2
