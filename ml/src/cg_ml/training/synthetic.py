"""Deterministic synthetic feature dataset generator for offline ML training & tests."""

from __future__ import annotations

import argparse
from datetime import datetime, timedelta, timezone
from pathlib import Path

import numpy as np
import pandas as pd

SYMBOLS = ("PEPE-USDT", "TURBO-USDT", "MEME-USDT", "FLOKI-USDT", "BONK-USDT")
FEATURES = [
    "volume_z",
    "price_change_pct",
    "taker_buy_ratio",
    "trade_count",
    "volume_usd",
    "qty_entropy",
]


def generate_synthetic_dataset(
    n_samples: int = 1500,
    pump_ratio: float = 0.06,
    seed: int = 42,
) -> pd.DataFrame:
    if n_samples < 20:
        raise ValueError("n_samples must be >= 20")
    if not (0.01 <= pump_ratio <= 0.5):
        raise ValueError("pump_ratio must be in [0.01, 0.5]")

    rng = np.random.default_rng(seed)
    n_pump = max(6, int(round(n_samples * pump_ratio)))
    n_normal = n_samples - n_pump
    n_organic = max(2, int(n_normal * 0.05))
    n_quiet = n_normal - n_organic

    vol_z = np.concatenate(
        [
            rng.normal(0.1, 1.0, n_quiet).clip(-2.5, 4.2),
            rng.uniform(4.5, 9.5, n_organic),
            rng.uniform(6.0, 24.0, n_pump),
        ]
    )
    price_chg = np.concatenate(
        [
            rng.normal(0.02, 1.3, n_quiet).clip(-8.0, 9.5),
            rng.uniform(5.0, 14.0, n_organic),
            rng.uniform(16.0, 85.0, n_pump),
        ]
    )
    taker = np.concatenate(
        [
            rng.normal(0.50, 0.09, n_quiet).clip(0.15, 0.82),
            rng.uniform(0.45, 0.63, n_organic),
            rng.uniform(0.76, 0.97, n_pump),
        ]
    )
    trades = np.concatenate(
        [
            rng.integers(15, 260, n_quiet).astype(float),
            rng.integers(300, 900, n_organic).astype(float),
            rng.integers(650, 4200, n_pump).astype(float),
        ]
    )
    vol_usd = np.concatenate(
        [
            rng.lognormal(8.6, 0.75, n_quiet),
            rng.lognormal(10.5, 0.5, n_organic),
            rng.lognormal(11.9, 0.65, n_pump),
        ]
    )
    entropy = np.concatenate(
        [
            rng.normal(3.4, 0.45, n_quiet).clip(1.2, 5.0),
            rng.normal(3.8, 0.3, n_organic).clip(2.5, 5.2),
            rng.normal(2.1, 0.5, n_pump).clip(0.6, 3.6),
        ]
    )
    labels = np.concatenate([np.zeros(n_normal, dtype=int), np.ones(n_pump, dtype=int)])

    perm = rng.permutation(n_samples)
    base_time = datetime(2026, 11, 1, 0, 0, 0, tzinfo=timezone.utc)
    ws_list, we_list, sym_list, case_list = [], [], [], []
    for i in range(n_samples):
        ws = base_time + timedelta(minutes=i)
        we = ws + timedelta(minutes=1)
        sym = SYMBOLS[int(perm[i]) % len(SYMBOLS)]
        ws_iso = ws.strftime("%Y-%m-%dT%H:%M:%SZ")
        ws_list.append(ws_iso)
        we_list.append(we.strftime("%Y-%m-%dT%H:%M:%SZ"))
        sym_list.append(sym)
        case_list.append(f"binance:{sym}:{int(ws.timestamp() * 1_000_000)}" if labels[perm[i]] == 1 else "")

    return pd.DataFrame(
        {
            "exchange": "binance",
            "symbol": sym_list,
            "window_start": ws_list,
            "window_end": we_list,
            "window_seconds": 60,
            "volume_z": np.round(vol_z[perm], 4),
            "price_change_pct": np.round(price_chg[perm], 4),
            "taker_buy_ratio": np.round(taker[perm], 4),
            "trade_count": trades[perm].astype(int),
            "volume_usd": np.round(vol_usd[perm], 2),
            "qty_entropy": np.round(entropy[perm], 4),
            "label": labels[perm],
            "case_id": case_list,
        }
    )


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--out", default="data/ml/synthetic_features.csv")
    parser.add_argument("--rows", type=int, default=2000)
    parser.add_argument("--seed", type=int, default=42)
    args = parser.parse_args()
    df = generate_synthetic_dataset(n_samples=args.rows, seed=args.seed)
    out = Path(args.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    df.to_csv(out, index=False)


if __name__ == "__main__":
    main()
