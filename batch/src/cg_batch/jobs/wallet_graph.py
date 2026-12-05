"""silver.onchain_transfers + silver.labels -> gold.wallet_edges, gold.wallet_risk (BAT-08/09)."""

from __future__ import annotations

import argparse

from cg_batch.jobs.gold_wallet_edges import run_gold_wallet_edges
from cg_batch.jobs.gold_wallet_risk import run_gold_wallet_risk


def main() -> None:
    parser = argparse.ArgumentParser(description="Run wallet_edges + wallet_risk pipeline.")
    parser.add_argument("--date", required=True)
    parser.add_argument("--days", type=int, default=30)
    parser.add_argument("--no-redis", action="store_true")
    args = parser.parse_args()
    run_gold_wallet_edges(args.date, lookback_days=args.days)
    run_gold_wallet_risk(args.date, push_redis=not args.no_redis)


if __name__ == "__main__":
    main()
