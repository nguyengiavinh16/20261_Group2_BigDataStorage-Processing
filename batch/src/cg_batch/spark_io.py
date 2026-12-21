"""Glue shared by the Spark jobs: pandas batches for mapInPandas/applyInPandas, day filters, Iceberg MERGE.

The helpers above the line are pure (pandas imported lazily) and unit-tested; the ones below need a
SparkSession. Column types are listed once in TYPES; anything not listed is a string.
"""

import math
from collections.abc import Iterable, Iterator
from datetime import date, timedelta

CHUNK_ROWS = 50_000  # rows per pandas batch handed back to Spark (bounds Python worker memory)
TYPES = {
    # silver.trades / minute_price
    "price": "double",
    "qty": "double",
    "quote_qty": "double",
    "quote_qty_usd": "double",
    "price_usd": "double",
    "event_ts_us": "bigint",
    "ingest_ts_us": "bigint",
    "minute_ts_us": "bigint",
    # silver.trades_quarantine
    "kafka_partition": "int",
    "kafka_offset": "bigint",
    "kafka_ts_us": "bigint",
    # gold.symbol_features_1m / symbol_baseline
    "window_seconds": "int",
    "window_start_ts_us": "bigint",
    "window_end_ts_us": "bigint",
    "trade_count": "bigint",
    "volume_base": "double",
    "volume_usd": "double",
    "open": "double",
    "high": "double",
    "low": "double",
    "close": "double",
    "vwap": "double",
    "price_change_pct": "double",
    "taker_buy_ratio": "double",
    "volume_z": "double",
    "baseline_volume_usd": "double",
    "is_complete": "boolean",
    "computed_at_ts_us": "bigint",
    "hour_of_day": "int",
    "mean_volume_usd": "double",
    "std_volume_usd": "double",
    "n_windows": "bigint",
    "baseline_days": "int",
    # silver.orderbook_snapshots
    "snapshot_ts_us": "bigint",
    "last_update_id": "bigint",
    "best_bid": "double",
    "best_ask": "double",
    "mid_price": "double",
    "spread_bps": "double",
    "bid_qty_5": "double",
    "ask_qty_5": "double",
    "bid_qty_20": "double",
    "ask_qty_20": "double",
    "imbalance_5": "double",
    "imbalance_20": "double",
    # silver.labels
    "confidence": "double",
    "valid_from_ts_us": "bigint",
    "valid_to_ts_us": "bigint",
    # silver.onchain_transfers / gold.wallet_*
    "block_number": "bigint",
    "block_ts_us": "bigint",
    "log_index": "int",
    "amount": "double",
    "amount_usd": "double",
    "total_usd": "double",
    "tx_count": "bigint",
    "first_ts_us": "bigint",
    "last_ts_us": "bigint",
    "risk_score": "double",
    "taint_score": "double",
    "hops_to_nearest_bad": "int",
    "is_exchange_wallet": "boolean",
    "pagerank": "double",
    "fan_in": "bigint",
    "fan_out": "bigint",
    "total_in_usd": "double",
    "total_out_usd": "double",
    "first_seen_ts_us": "bigint",
    "last_seen_ts_us": "bigint",
}
PANDAS_TYPES = {"bigint": "Int64", "int": "Int32", "double": "float64", "boolean": "boolean"}


def spark_schema(fields: Iterable[str], extra: Iterable[str] = ("dt",)) -> str:
    """DDL schema string of a pandas UDF output (record fields + `extra` string columns)."""
    return ", ".join(f"{f} {TYPES.get(f, 'string')}" for f in (*fields, *extra))


def day_ranges(days: Iterable[str]) -> list[tuple[date, date]]:
    """Contiguous [start, end) ranges covering the given days."""
    ranges: list[list[date]] = []
    for d in sorted({date.fromisoformat(str(x)) for x in days}):
        if ranges and ranges[-1][1] == d:
            ranges[-1][1] = d + timedelta(days=1)
        else:
            ranges.append([d, d + timedelta(days=1)])
    return [(a, b) for a, b in ranges]


def day_predicate(column: str, days: Iterable[str]) -> str:
    """SQL filter on a TIMESTAMP column for the given days; prunes Iceberg days() partitions in MERGE."""
    parts = [
        f"({column} >= TIMESTAMP '{a.isoformat()} 00:00:00'"
        f" AND {column} < TIMESTAMP '{b.isoformat()} 00:00:00')"
        for a, b in day_ranges(days)
    ]
    if not parts:
        raise ValueError("no days")
    return "(" + " OR ".join(parts) + ")"


def to_frames(
    records: Iterable[dict], fields: tuple[str, ...], dt: str | None = None, size: int = CHUNK_ROWS
):
    """Records → pandas DataFrames of ≤ size rows with Spark-compatible (nullable) dtypes.

    `dt` adds a constant string column (day of the input file/partition); None leaves it out.
    """
    batch: list[dict] = []
    for rec in records:
        batch.append(rec)
        if len(batch) >= size:
            yield frame(batch, fields, dt)
            batch = []
    if batch:
        yield frame(batch, fields, dt)


def frame(batch: list[dict], fields: tuple[str, ...], dt: str | None = None):
    import pandas as pd

    df = pd.DataFrame.from_records(batch, columns=list(fields))
    for col in fields:
        kind = PANDAS_TYPES.get(TYPES.get(col, "string"))
        if kind:
            df[col] = df[col].astype(kind)
    if dt is not None:
        df["dt"] = dt
    return df


def concat_frames(frames: Iterable, fields: tuple[str, ...]):
    """One DataFrame for applyInPandas (which must return exactly one), empty but typed if no rows."""
    import pandas as pd

    parts = list(frames)
    return pd.concat(parts, ignore_index=True) if parts else frame([], fields)


def pandas_records(pdf) -> list[dict]:
    """pandas rows → dicts with None (not NaN/NA) for nulls, as the shared pure functions expect."""
    return [{k: _plain(v) for k, v in rec.items()} for rec in pdf.to_dict("records")]


def _plain(value):
    import pandas as pd

    if value is None or value is pd.NA or value is pd.NaT:
        return None
    if isinstance(value, float) and math.isnan(value):
        return None
    if hasattr(value, "item"):  # numpy scalar → Python
        value = value.item()
        if isinstance(value, float) and math.isnan(value):
            return None
    return value


# ----------------------------------------------------------------------------------------------- Spark


def list_keys(s3, bucket: str, prefix: str) -> Iterator[str]:
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefix):
        for obj in page.get("Contents", []):
            yield obj["Key"]


def total_records(spark, table: str, branch: str = "main") -> int:
    rows = spark.sql(
        f"SELECT s.summary['total-records'] AS n FROM {table}.refs r"
        f" JOIN {table}.snapshots s ON s.snapshot_id = r.snapshot_id WHERE r.name = '{branch}'"
    ).collect()
    return int(rows[0]["n"]) if rows and rows[0]["n"] is not None else 0


def minute_prices(spark, catalog: str, days: Iterable[str]) -> dict[tuple[str, int], float]:
    """silver.minute_price of the given days as {(asset, minute_ts_us): price_usd} (to broadcast)."""
    rows = (
        spark.table(f"{catalog}.silver.minute_price")
        .where(day_predicate("minute_ts", days))
        .select("asset", "minute_ts_us", "price_usd")
        .collect()
    )
    return {(r["asset"], r["minute_ts_us"]): r["price_usd"] for r in rows}


def merge_into(
    spark,
    table: str,
    src,
    on: str,
    *,
    when_matched: str = "",
    insert: bool = True,
    branch: str = "main",
) -> int:
    """MERGE `src` into `table` (`t` = target, `s` = source); returns the net number of rows added.

    `when_matched` is an optional clause such as "WHEN MATCHED THEN UPDATE SET *". `branch` = an existing
    Iceberg branch to write instead of the published table.
    """
    view = f"cg_src_{table.replace('.', '_')}"
    src.createOrReplaceTempView(view)
    clauses = [c for c in (when_matched, "WHEN NOT MATCHED THEN INSERT *" if insert else "") if c]
    target = table if branch == "main" else f"{table}.branch_{branch}"
    before = total_records(spark, table, branch)
    spark.sql(f"MERGE INTO {target} t USING {view} s ON {on} {' '.join(clauses)}")
    return total_records(spark, table, branch) - before
