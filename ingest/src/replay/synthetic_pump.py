"""Generate deterministic 7-column Binance Vision CSV/ZIP synthetic pump-and-dump scenarios."""

from __future__ import annotations

import argparse
import csv
import io
import random
import zipfile
from dataclasses import dataclass
from pathlib import Path

from cryptoguard_common.log import get_logger
from cryptoguard_common.timeutil import iso_to_us


@dataclass(frozen=True)
class PumpScenarioConfig:
    symbol: str = "PEPEUSDT"
    start_iso: str = "2026-11-16T06:30:00Z"
    base_price: float = 0.00002000
    baseline_minutes: int = 30
    pump_minutes: int = 5
    dump_minutes: int = 5
    baseline_trades_per_min: int = 40
    pump_trade_rate_mult: int = 6
    pump_order_size_mult: float = 5.0
    pump_price_gain_pct: float = 60.0
    pump_taker_buy_prob: float = 0.90
    dump_trade_rate_mult: int = 5
    dump_order_size_mult: float = 4.0
    dump_end_gain_pct: float = 5.0
    dump_taker_buy_prob: float = 0.15
    baseline_order_usd: float = 100.0
    start_trade_id: int = 500_000_001
    use_microseconds: bool = True
    seed: int = 42


def generate_synthetic_pump_rows(cfg: PumpScenarioConfig) -> list[list[str]]:
    """Generate 7-column Binance Vision rows `[trade_id, price, qty, quote_qty, time, is_buyer_maker, is_best_match]`."""
    rng = random.Random(cfg.seed)
    start_us = iso_to_us(cfg.start_iso)
    ts_div = 1 if cfg.use_microseconds else 1_000

    rows: list[list[str]] = []
    trade_id = cfg.start_trade_id
    peak_price = cfg.base_price * (1.0 + cfg.pump_price_gain_pct / 100.0)
    dump_end_price = cfg.base_price * (1.0 + cfg.dump_end_gain_pct / 100.0)

    def _emit_minute(
        minute_idx: int,
        n_trades: int,
        p_start: float,
        p_end: float,
        order_usd_mean: float,
        taker_buy_prob: float,
        noise_pct: float,
    ) -> None:
        nonlocal trade_id
        minute_start_us = start_us + minute_idx * 60_000_000
        offsets_us = sorted(rng.randint(50_000, 59_950_000) for _ in range(n_trades))
        for i, off_us in enumerate(offsets_us):
            frac = (i + 1) / max(1, n_trades)
            trend_price = p_start + (p_end - p_start) * frac
            price = max(1e-12, trend_price * (1.0 + rng.uniform(-noise_pct, noise_pct)))
            usd_val = order_usd_mean * rng.uniform(0.75, 1.25)
            qty = usd_val / price
            quote_qty = price * qty
            is_taker_buy = rng.random() < taker_buy_prob
            is_buyer_maker = not is_taker_buy
            raw_time = (minute_start_us + off_us) // ts_div
            rows.append(
                [
                    str(trade_id),
                    f"{price:.8f}",
                    f"{qty:.4f}",
                    f"{quote_qty:.6f}",
                    str(raw_time),
                    str(is_buyer_maker),
                    "True",
                ]
            )
            trade_id += 1

    cur_price = cfg.base_price
    for m in range(cfg.baseline_minutes):
        next_price = cfg.base_price * (1.0 + rng.uniform(-0.008, 0.008))
        _emit_minute(m, cfg.baseline_trades_per_min, cur_price, next_price, cfg.baseline_order_usd, 0.50, 0.002)
        cur_price = next_price

    pump_start_price = cur_price
    for step in range(cfg.pump_minutes):
        m = cfg.baseline_minutes + step
        p0 = pump_start_price + (peak_price - pump_start_price) * (step / max(1, cfg.pump_minutes))
        p1 = pump_start_price + (peak_price - pump_start_price) * ((step + 1) / max(1, cfg.pump_minutes))
        _emit_minute(
            m,
            cfg.baseline_trades_per_min * cfg.pump_trade_rate_mult,
            p0,
            p1,
            cfg.baseline_order_usd * cfg.pump_order_size_mult,
            cfg.pump_taker_buy_prob,
            0.004,
        )

    for step in range(cfg.dump_minutes):
        m = cfg.baseline_minutes + cfg.pump_minutes + step
        p0 = peak_price + (dump_end_price - peak_price) * (step / max(1, cfg.dump_minutes))
        p1 = peak_price + (dump_end_price - peak_price) * ((step + 1) / max(1, cfg.dump_minutes))
        _emit_minute(
            m,
            cfg.baseline_trades_per_min * cfg.dump_trade_rate_mult,
            p0,
            p1,
            cfg.baseline_order_usd * cfg.dump_order_size_mult,
            cfg.dump_taker_buy_prob,
            0.005,
        )

    return rows


def write_synthetic_pump_file(out_path: Path, cfg: PumpScenarioConfig) -> int:
    rows = generate_synthetic_pump_rows(cfg)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    if out_path.suffix.lower() == ".zip":
        buf = io.StringIO()
        csv.writer(buf, lineterminator="\n").writerows(rows)
        with zipfile.ZipFile(out_path, "w", compression=zipfile.ZIP_DEFLATED) as zf:
            zf.writestr(out_path.with_suffix(".csv").name, buf.getvalue())
    else:
        with out_path.open("w", encoding="utf-8", newline="") as fh:
            csv.writer(fh, lineterminator="\n").writerows(rows)
    return len(rows)


def main() -> None:
    parser = argparse.ArgumentParser(description="Generate synthetic Binance Vision pump-and-dump CSV/ZIP.")
    parser.add_argument("--symbol", default="PEPEUSDT")
    parser.add_argument("--out", default="data/synthetic/PEPEUSDT-trades-2026-11-16.csv")
    parser.add_argument("--start-iso", default="2026-11-16T06:30:00Z")
    parser.add_argument("--base-price", type=float, default=0.00002000)
    parser.add_argument("--baseline-minutes", type=int, default=30)
    parser.add_argument("--pump-minutes", type=int, default=5)
    parser.add_argument("--dump-minutes", type=int, default=5)
    parser.add_argument("--seed", type=int, default=42)
    args = parser.parse_args()

    log = get_logger("replay.synthetic_pump")
    cfg = PumpScenarioConfig(
        symbol=args.symbol.upper(),
        start_iso=args.start_iso,
        base_price=args.base_price,
        baseline_minutes=args.baseline_minutes,
        pump_minutes=args.pump_minutes,
        dump_minutes=args.dump_minutes,
        seed=args.seed,
    )
    count = write_synthetic_pump_file(Path(args.out), cfg)
    log.info("generated %d synthetic trades for %s at %s", count, cfg.symbol, args.out)


if __name__ == "__main__":
    main()
