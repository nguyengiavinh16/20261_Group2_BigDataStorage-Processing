"""Local binance.vision files of the pump events → Gold-shaped training features, without Spark (MLS-08).

    PYTHONPATH=batch/src python -m cg_batch.tools.pump_history --raw <dir> --events ground_truth.csv --out f.parquet

<dir> holds trades/<SYMBOL>-trades-<day>.zip and klines_1m/BTCUSDT-1m-<day>.zip. Parsing, windows and baselines are
the pipeline's own functions (silver.trade_records, gold.symbol_features, gold.features_with_baselines).

Rows: the pump day, the day after when it was announced late, and up to CONTROL_DAYS days before it as normal
days. The Gold job only loads the pump day; a control day's baseline has 4 to 6 days instead of 7, because
nothing older is downloaded.
"""

import argparse
import csv
from collections import Counter, defaultdict
from concurrent.futures import ProcessPoolExecutor
from datetime import date, timedelta
from pathlib import Path

from cg_batch import gold, silver
from cg_batch.sources.pump_dataset import announce_day, replay_days
from cryptoguard_common.config import load_config
from cryptoguard_common.reference import SymbolInfo, symbol_map
from cryptoguard_common.timeutil import now_us

CONTROL_DAYS = 3


def target_days(announce_ts_us: int, have: set[date], baseline_days: int) -> set[date]:
    """Days that get training rows: they need a file and at least baseline_days - CONTROL_DAYS earlier files."""
    pump_day = announce_day(announce_ts_us)
    wanted = {d for d in replay_days(announce_ts_us, CONTROL_DAYS, with_late_next_day=True)}
    earlier = {
        d: sum(d - timedelta(days=i) in have for i in range(1, baseline_days + 1)) for d in wanted
    }
    return {
        d
        for d in wanted
        if d in have and (d >= pump_day or earlier[d] >= baseline_days - CONTROL_DAYS)
    }


def day_features(
    path: Path, native: str, prices: dict, computed_at: int
) -> tuple[list[dict], Counter]:
    """One trades file → 60 s Binance windows without baseline, plus counts of the rows read and rejected."""
    trades, counts = [], Counter()
    records = silver.trade_records(
        path.read_bytes(), native, ingest_ts_us=computed_at, prices=prices
    )
    for rec in records:
        counts[rec["reject_reason"] or "trades"] += 1
        if rec["reject_reason"] is None:
            trades.append(rec)
            counts["usd_missing"] += rec["quote_qty_usd"] is None
    if not trades:
        return [], counts
    rows = gold.features_for_trades(
        trades,
        symbol=trades[0]["symbol"],
        exchange="binance",
        window_seconds=gold.BASELINE_WINDOW,
        computed_at_ts_us=computed_at,
    )
    return [r | {"source": "binance_vision"} for r in rows], counts


def symbol_rows(job: tuple) -> tuple[list[dict], Counter]:
    raw, symbol, announced, baseline_days, computed_at = job
    native = symbol.replace("-", "")
    # Most pumped coins are not in contracts/reference/symbol_map.csv, which decides what the live pipeline accepts.
    # The event list names their canonical symbol, so they are added to this process's copy only.
    symbol_map().setdefault(("binance", native), SymbolInfo(symbol, *symbol.split("-")))
    files = {
        date.fromisoformat(p.stem[-10:]): p for p in (raw / "trades").glob(f"{native}-trades-*.zip")
    }
    features, counts = [], Counter()
    for day, path in sorted(files.items()):
        prices = {}
        klines = raw / "klines_1m" / f"BTCUSDT-1m-{day}.zip"
        if klines.is_file():
            for p in silver.minute_price_records(klines.read_bytes(), "BTCUSDT"):
                if p["reject_reason"] is None:
                    prices[p["asset"], p["minute_ts_us"]] = p["price_usd"]
        rows, n = day_features(path, native, prices, computed_at)
        features += rows
        counts += n
    days = set().union(*(target_days(ts, set(files), baseline_days) for ts in announced))
    return gold.features_with_baselines(features, days=days, baseline_days=baseline_days)[0], counts


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--raw", required=True, type=Path)
    parser.add_argument(
        "--events", required=True, type=Path, help="event_id,symbol,start_ts_us,..."
    )
    parser.add_argument("--out", required=True, type=Path)
    parser.add_argument("--workers", type=int, default=6)
    args = parser.parse_args(argv)

    import pandas as pd

    baseline_days, computed_at = int(load_config()["detector"]["baseline_days"]), now_us()
    announced = defaultdict(list)
    with args.events.open(newline="", encoding="utf-8") as f:
        for r in csv.DictReader(f):
            announced[r["symbol"]].append(int(r["start_ts_us"]))
    jobs = [(args.raw, s, ts, baseline_days, computed_at) for s, ts in sorted(announced.items())]
    rows, counts = [], Counter()
    with ProcessPoolExecutor(args.workers) as pool:
        for part, n in pool.map(symbol_rows, jobs):
            rows += part
            counts += n
    frame = pd.DataFrame(rows, columns=list(gold.FEATURE_COLUMNS))
    args.out.parent.mkdir(parents=True, exist_ok=True)
    frame.to_parquet(args.out, index=False)
    print(f"{len(frame)} windows, {frame['symbol'].nunique()} symbols, input {dict(counts)}")


if __name__ == "__main__":
    main()
