"""Labelled synthetic pump-and-dumps on top of COLLECTED trades, for ML training (R2 → R5).

Live markets almost never contain a labelled pump, so the retraining loop (docs/integration/
ml-retraining.md) needs positives. This module injects pumps into a copy of real canonical trades of
one symbol/exchange, calibrated on those trades (trade size, trade rate, 1-minute volatility), and
writes three files that never touch a live topic or a live table:

  trades.jsonl    canonical_trade.v1 rows (real + injected), all tagged replay_run_id=<run_id>
  features.jsonl  gold.symbol_features_1m-shaped rows, computed with the shared window_features
  labels.csv      gold.pump_cases columns (source=synthetic), one row per injected pump

Injected trades are recognisable on purpose (trade_id prefix "inj-"): models must never use trade_id
or ingest_ts_us as a feature. Pure functions + a thin CLI:

  PYTHONPATH=ingest/src python -m replay.inject --trades real.jsonl --out-dir data/tmp/inject \
      --run-id syn-20261221 --events 5 --seed 7
"""

from __future__ import annotations

import argparse
import csv
import json
import math
import random
import statistics
from collections import defaultdict
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from pathlib import Path

from cryptoguard_common.contracts import validate
from cryptoguard_common.features import volume_zscore, window_features
from cryptoguard_common.timeutil import floor_to_window

MINUTE_US = 60_000_000
LABEL_COLUMNS = (
    "pump_id",
    "symbol",
    "exchange",
    "announce_ts_us",
    "source",
    "has_trade_data",
    "notes",
)


@dataclass(frozen=True)
class Calibration:
    """What a normal minute of this market looks like (from the real trades)."""

    median_qty: float
    trades_per_min: float
    sigma_1m_pct: float  # stdev of 1-minute close-to-close returns, in %
    last_price: float


@dataclass(frozen=True)
class PumpSpec:
    intensity_sigma: float = 8.0  # pump rise = intensity × σ_1m × √pump_minutes
    pump_minutes: int = 3
    dump_minutes: int = 5
    dump_fraction: float = 0.6  # dump gives back this share of the rise
    rate_multiplier: float = 5.0  # injected trades per minute = multiplier × normal rate
    buy_ratio_pump: float = 0.85
    buy_ratio_dump: float = 0.2


def calibrate(trades: list[Mapping]) -> Calibration:
    if len(trades) < 2:
        raise ValueError("need at least 2 real trades to calibrate")
    rows = sorted(trades, key=lambda t: (t["event_ts_us"], str(t["trade_id"])))
    per_min: dict[int, list[Mapping]] = defaultdict(list)
    for t in rows:
        per_min[floor_to_window(t["event_ts_us"], 60)].append(t)
    closes = [float(v[-1]["price"]) for _, v in sorted(per_min.items())]
    rets = [(b / a - 1) * 100 for a, b in zip(closes, closes[1:], strict=False) if a > 0]
    sigma = statistics.pstdev(rets) if len(rets) >= 2 else 0.0
    return Calibration(
        median_qty=statistics.median(float(t["qty"]) for t in rows),
        trades_per_min=len(rows) / max(len(per_min), 1),
        sigma_1m_pct=max(sigma, 0.01),  # floor: a perfectly flat sample would give a zero-size pump
        last_price=float(rows[-1]["price"]),
    )


def _template(trades: list[Mapping]) -> Mapping:
    first = trades[0]
    if len({(t["exchange"], t["native_symbol"]) for t in trades}) != 1:
        raise ValueError("inject into one exchange/native_symbol at a time")
    return first


def inject_pump(
    real: list[Mapping],
    *,
    start_ts_us: int,
    index: int,
    run_id: str,
    cal: Calibration,
    spec: PumpSpec,
    rng: random.Random,
) -> list[dict]:
    """Pump then dump starting at start_ts_us, priced from the last real trade before it."""
    tpl = _template(real)
    before = [t for t in real if t["event_ts_us"] < start_ts_us]
    p0 = float(before[-1]["price"]) if before else cal.last_price
    rise = spec.intensity_sigma * cal.sigma_1m_pct * math.sqrt(spec.pump_minutes) / 100
    top = p0 * (1 + rise)
    bottom = top - spec.dump_fraction * (top - p0)
    rate = max(1, round(cal.trades_per_min * spec.rate_multiplier))
    out: list[dict] = []
    phases = (
        (spec.pump_minutes, p0, top, spec.buy_ratio_pump),
        (spec.dump_minutes, top, bottom, spec.buy_ratio_dump),
    )
    t0 = start_ts_us
    for minutes, a, b, buy_ratio in phases:
        n = rate * minutes
        for k in range(n):
            frac = (k + 1) / n
            price = a + (b - a) * frac
            price *= 1 + rng.gauss(0, cal.sigma_1m_pct / 400)  # small noise around the path
            qty = cal.median_qty * math.exp(rng.gauss(math.log(2.0), 0.5))  # bigger than normal
            ts = t0 + int(k * minutes * MINUTE_US / n) + rng.randrange(0, 1000)
            trade_id = f"inj-{run_id}-{index}-{len(out)}"
            quote = price * qty
            out.append(
                {
                    "schema_version": "1.0",
                    "event_id": f"{tpl['exchange']}:{tpl['native_symbol']}:{trade_id}",
                    "exchange": tpl["exchange"],
                    "symbol": tpl["symbol"],
                    "base": tpl["base"],
                    "quote": tpl["quote"],
                    "native_symbol": tpl["native_symbol"],
                    "trade_id": trade_id,
                    "price": price,
                    "qty": qty,
                    "quote_qty": quote,
                    "quote_qty_usd": quote if tpl.get("quote_qty_usd") is not None else None,
                    "taker_side": "buy" if rng.random() < buy_ratio else "sell",
                    "event_ts_us": ts,
                    "ingest_ts_us": ts + 150_000,
                    "replay_run_id": run_id,
                }
            )
        t0 += minutes * MINUTE_US
    return out


def plan_starts(real: list[Mapping], events: int, spec: PumpSpec, rng: random.Random) -> list[int]:
    """Minute-aligned starts inside the real span, spaced so pumps never overlap (≥ 60 min apart)."""
    lo = floor_to_window(min(t["event_ts_us"] for t in real), 60) + 30 * MINUTE_US
    hi = (
        floor_to_window(max(t["event_ts_us"] for t in real), 60)
        - (spec.pump_minutes + spec.dump_minutes) * MINUTE_US
    )
    slots = list(range(lo, hi, 60 * MINUTE_US))
    if len(slots) < events:
        raise ValueError(
            f"real data spans {len(slots)} free hour(s); need {events} (collect a longer window)"
        )
    return sorted(rng.sample(slots, events))


def features(trades: Iterable[Mapping], run_id: str) -> list[dict]:
    """1-minute gold-shaped rows per exchange; volume_z against the run's own quiet minutes."""
    rows = list(trades)
    tpl = _template([t for t in rows if not str(t["trade_id"]).startswith("inj-")] or rows)
    per_min: dict[int, list[Mapping]] = defaultdict(list)
    for t in rows:
        per_min[floor_to_window(t["event_ts_us"], 60)].append(t)
    out = []
    for start, ts in sorted(per_min.items()):
        f = window_features(
            ts,
            symbol=tpl["symbol"],
            exchange=tpl["exchange"],
            window_seconds=60,
            window_start_ts_us=start,
            computed_at_ts_us=start + MINUTE_US,
            replay_run_id=run_id,
        )
        if f:
            f["_injected"] = any(str(t["trade_id"]).startswith("inj-") for t in ts)
            out.append(f)
    quiet = [f["volume_usd"] for f in out if not f["_injected"] and f["volume_usd"] is not None]
    mean = statistics.fmean(quiet) if quiet else None
    std = statistics.pstdev(quiet) if len(quiet) >= 2 else None
    for f in out:
        f["baseline_volume_usd"] = mean
        f["volume_z"] = volume_zscore(f["volume_usd"], mean, std)
        del f["_injected"]
        validate(f, "symbol_features_1m.v1")
    return out


def label_row(tpl: Mapping, run_id: str, index: int, start_ts_us: int, spec: PumpSpec) -> dict:
    return {
        "pump_id": f"syn-{run_id}-{index}",
        "symbol": tpl["symbol"],
        "exchange": tpl["exchange"],
        "announce_ts_us": start_ts_us,
        "source": "synthetic",
        "has_trade_data": True,
        "notes": f"intensity_sigma={spec.intensity_sigma};pump_min={spec.pump_minutes};"
        f"dump_min={spec.dump_minutes};rate_x={spec.rate_multiplier}",
    }


def build(
    real: list[Mapping], *, run_id: str, events: int, seed: int, spec: PumpSpec = PumpSpec()
) -> tuple[list[dict], list[dict], list[dict]]:
    """→ (trades, features, labels). Deterministic for the same inputs and seed."""
    if not run_id or run_id.startswith(("live", "canonical")):
        raise ValueError("run_id must name a synthetic run, never a live stream")
    real = sorted(real, key=lambda t: (t["event_ts_us"], str(t["trade_id"])))
    tpl = _template(real)
    rng = random.Random(seed)
    cal = calibrate(real)
    starts = plan_starts(real, events, spec, rng)
    injected, labels = [], []
    for i, start in enumerate(starts):
        injected += inject_pump(
            real, start_ts_us=start, index=i, run_id=run_id, cal=cal, spec=spec, rng=rng
        )
        labels.append(label_row(tpl, run_id, i, start, spec))
    trades = sorted(
        [dict(t) | {"replay_run_id": run_id} for t in real] + injected,
        key=lambda t: (t["event_ts_us"], str(t["trade_id"])),
    )
    for t in trades:
        validate(t, "canonical_trade.v1")
    return trades, features(trades, run_id), labels


def write(out_dir: Path, trades: list[dict], feats: list[dict], labels: list[dict]) -> None:
    out_dir.mkdir(parents=True, exist_ok=True)
    for name, rows in (("trades.jsonl", trades), ("features.jsonl", feats)):
        with (out_dir / name).open("w", encoding="utf-8", newline="\n") as fh:
            fh.writelines(json.dumps(r, separators=(",", ":")) + "\n" for r in rows)
    with (out_dir / "labels.csv").open("w", encoding="utf-8", newline="") as fh:
        w = csv.DictWriter(fh, fieldnames=LABEL_COLUMNS)
        w.writeheader()
        w.writerows(labels)


def main(argv: list[str] | None = None) -> None:
    p = argparse.ArgumentParser(description="Inject labelled synthetic pumps into collected trades")
    p.add_argument(
        "--trades", type=Path, required=True, help="canonical_trade.v1 JSONL, one market"
    )
    p.add_argument("--out-dir", type=Path, required=True)
    p.add_argument("--run-id", required=True)
    p.add_argument("--events", type=int, default=5)
    p.add_argument("--seed", type=int, default=7)
    p.add_argument("--intensity-sigma", type=float, default=PumpSpec.intensity_sigma)
    a = p.parse_args(argv)
    real = [json.loads(x) for x in a.trades.read_text(encoding="utf-8").splitlines() if x.strip()]
    trades, feats, labels = build(
        real,
        run_id=a.run_id,
        events=a.events,
        seed=a.seed,
        spec=PumpSpec(intensity_sigma=a.intensity_sigma),
    )
    write(a.out_dir, trades, feats, labels)
    print(
        json.dumps(
            {
                "run_id": a.run_id,
                "trades": len(trades),
                "injected": sum(str(t["trade_id"]).startswith("inj-") for t in trades),
                "features": len(feats),
                "labels": len(labels),
                "out_dir": str(a.out_dir),
            }
        )
    )


if __name__ == "__main__":
    main()
