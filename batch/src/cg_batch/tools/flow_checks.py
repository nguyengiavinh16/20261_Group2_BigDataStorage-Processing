"""Health checks of the live flows (trades on 4 exchanges, on-chain, order book), read from Iceberg.

    PYTHONPATH=batch/src python -m cg_batch.tools.flow_checks [--minutes 30 | --since "2026-12-15 12:33:00"]
                                                             [--check freshness --check reconcile ...]

Each check is one SQL query over the rows written since the given time (UTC). What a healthy result looks like and
what an abnormal one means: batch/FLOW_CHECKS.md.
"""

import argparse
from datetime import datetime, timedelta, timezone

CHECKS = {
    # is every flow still arriving? lag_s = seconds since its newest row
    "freshness": """
SELECT 'trades' AS flow, exchange AS part, count(*) AS rows, max(event_ts) AS newest,
       round(unix_timestamp(current_timestamp()) - unix_timestamp(max(event_ts))) AS lag_s
FROM {cat}.silver.trades WHERE event_ts >= {since} GROUP BY exchange
UNION ALL
SELECT 'onchain', token_symbol, count(*), max(block_ts),
       round(unix_timestamp(current_timestamp()) - unix_timestamp(max(block_ts)))
FROM {cat}.silver.onchain_transfers WHERE block_ts >= {since} GROUP BY token_symbol
UNION ALL
SELECT 'orderbook', symbol, count(*), max(snapshot_ts),
       round(unix_timestamp(current_timestamp()) - unix_timestamp(max(snapshot_ts)))
FROM {cat}.silver.orderbook_snapshots WHERE snapshot_ts >= {since} GROUP BY symbol
ORDER BY flow, part""",
    # per (exchange, symbol, minute) closed by the watermark: volume, duplicates, lost Binance ids, delay
    "quality": """
SELECT exchange, count(*) AS symbol_minutes, sum(records_in) AS msgs, min(records_in) AS min_msgs_per_minute,
       sum(duplicates) AS duplicates, sum(coalesce(missing_ids, 0)) AS missing_ids,
       round(percentile_approx(p95_ingest_lag_ms, 0.5)) AS p95_lag_ms_median, round(max(max_ingest_lag_ms)) AS max_lag_ms
FROM {cat}.gold.stream_quality_1m WHERE window_start >= {since} GROUP BY exchange ORDER BY exchange""",
    # three independent counts of the same minute must agree: Silver rows, the stateful quality query, Gold features.
    # Only minutes the watermark has closed (the open ones are not in stream_quality_1m yet). Empty = healthy.
    "reconcile": """
WITH s AS (SELECT exchange, symbol, date_trunc('minute', event_ts) AS m, count(*) AS n
           FROM {cat}.silver.trades WHERE event_ts >= {since} GROUP BY 1, 2, 3),
     q AS (SELECT exchange, symbol, window_start AS m, records_in - duplicates AS n
           FROM {cat}.gold.stream_quality_1m WHERE window_start >= {since}),
     g AS (SELECT exchange, symbol, window_start AS m, trade_count AS n
           FROM {cat}.gold.symbol_features_1m WHERE window_start >= {since} AND exchange <> 'ALL'),
     closed AS (SELECT max(window_start) AS m FROM {cat}.gold.stream_quality_1m)
SELECT s.exchange, s.symbol, s.m AS minute, s.n AS silver, q.n AS quality, g.n AS gold
FROM s LEFT JOIN q USING (exchange, symbol, m) LEFT JOIN g USING (exchange, symbol, m)
WHERE s.m <= (SELECT m FROM closed) AND NOT (s.n <=> q.n AND s.n <=> g.n)
ORDER BY minute, exchange, symbol""",
    # 1-minute VWAP of each exchange against the median of all exchanges for the same base asset, in bps
    "cross_exchange": """
WITH f AS (SELECT split(symbol, '-')[0] AS base, exchange, window_start, vwap
           FROM {cat}.gold.symbol_features_1m WHERE window_start >= {since} AND exchange <> 'ALL'),
     med AS (SELECT base, window_start, percentile_approx(vwap, 0.5) AS med FROM f GROUP BY 1, 2)
SELECT base, exchange, count(*) AS minutes, round(avg(vwap / med - 1) * 1e4, 1) AS avg_dev_bps,
       round(max(abs(vwap / med - 1)) * 1e4, 1) AS max_abs_dev_bps
FROM f JOIN med USING (base, window_start) GROUP BY 1, 2 ORDER BY 1, 2""",
    # snapshots per full minute (first and last minute are partial), crossed books, depth, spread
    "orderbook": """
WITH per_min AS (SELECT symbol, date_trunc('minute', snapshot_ts) AS m, count(*) AS snaps,
                        sum(int(best_bid >= best_ask)) AS crossed, min(least(size(bids), size(asks))) AS levels,
                        max(spread_bps) AS max_spread, avg(imbalance_5) AS imb5
                 FROM {cat}.silver.orderbook_snapshots WHERE snapshot_ts >= {since} GROUP BY 1, 2),
     ranked AS (SELECT *, m = min(m) OVER (PARTITION BY symbol) OR m = max(m) OVER (PARTITION BY symbol) AS edge
                FROM per_min)
SELECT symbol, sum(snaps) AS snapshots, count(*) AS minutes, min(IF(edge, NULL, snaps)) AS min_snaps_full_minute,
       sum(crossed) AS crossed, min(levels) AS min_levels, round(max(max_spread), 3) AS max_spread_bps,
       round(avg(imb5), 3) AS avg_imbalance_5
FROM ranked GROUP BY symbol ORDER BY symbol""",
    # the order book mid price and the trades of the same minute come from different streams: they must agree
    "book_vs_trades": """
SELECT o.symbol, count(*) AS minutes, round(avg(abs(o.mid / f.vwap - 1)) * 1e4, 2) AS avg_dev_bps,
       round(max(abs(o.mid / f.vwap - 1)) * 1e4, 2) AS max_dev_bps
FROM (SELECT symbol, date_trunc('minute', snapshot_ts) AS m, avg(mid_price) AS mid
      FROM {cat}.silver.orderbook_snapshots WHERE snapshot_ts >= {since} GROUP BY 1, 2) o
JOIN {cat}.gold.symbol_features_1m f ON f.symbol = o.symbol AND f.exchange = 'binance' AND f.window_start = o.m
GROUP BY o.symbol ORDER BY o.symbol""",
    # blocks seen vs the block range (USDT/USDC move in nearly every block), USD and status mix
    "onchain": """
SELECT count(*) AS transfers, count(DISTINCT block_number) AS blocks,
       max(block_number) - min(block_number) + 1 - count(DISTINCT block_number) AS blocks_without_rows,
       sum(int(amount_usd IS NULL)) AS usd_missing, sum(int(status = 'pending')) AS pending,
       sum(int(status = 'confirmed')) AS confirmed, sum(int(status = 'retracted')) AS retracted,
       round(sum(amount_usd)) AS usd_total
FROM {cat}.silver.onchain_transfers WHERE block_ts >= {since}""",
    # every message the stream job could not use, per topic and reason. Empty = healthy.
    "quarantine": """
SELECT topic, reject_reason, count(*) AS messages, max(kafka_ts) AS newest
FROM {cat}.silver.trades_quarantine WHERE kafka_ts >= {since} GROUP BY 1, 2 ORDER BY 1, 2""",
}


def queries(catalog: str, since: datetime, names: list[str] | None = None) -> dict[str, str]:
    """{check: SQL} for rows written at or after `since` (UTC)."""
    ts = f"TIMESTAMP '{since:%Y-%m-%d %H:%M:%S}'"
    return {n: CHECKS[n].format(cat=catalog, since=ts) for n in (names or CHECKS)}


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="health checks of the live flows")
    window = parser.add_mutually_exclusive_group()
    window.add_argument("--minutes", type=int, default=30, help="look back this long (default 30)")
    window.add_argument("--since", help="UTC start, e.g. '2026-12-15 12:33:00'")
    parser.add_argument(
        "--check", action="append", choices=sorted(CHECKS), help="repeatable; default all"
    )
    args = parser.parse_args(argv)

    from cg_batch.spark_session import get_spark
    from cryptoguard_common.config import load_config

    since = (
        datetime.fromisoformat(args.since)
        if args.since
        else datetime.now(timezone.utc) - timedelta(minutes=args.minutes)
    )
    cfg = load_config()
    spark = get_spark("cg-flow-checks", cfg)
    try:
        for name, sql in queries(cfg["iceberg"]["catalog_name"], since, args.check).items():
            print(f"== {name} (since {since:%Y-%m-%d %H:%M:%S} UTC)")
            spark.sql(sql).show(100, truncate=False)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
