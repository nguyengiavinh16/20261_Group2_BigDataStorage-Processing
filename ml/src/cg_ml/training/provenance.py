"""Resolve legacy Gold provenance from actual Silver trades, never from calendar dates.

Local snapshots are scanned in bounded Arrow batches. Iceberg uses an executor-side
aggregation with the same exact key, source and trade-count checks.
"""

from pathlib import Path

from cg_ml.mllib.spec import MINUTE_US

KEY = ["symbol", "exchange", "window_start_ts_us"]
SOURCES = ("live", "binance_vision")


def recover_local(rows, silver: Path):
    import pandas as pd
    import pyarrow.parquet as pq

    rows = rows.copy()
    if "source" not in rows:
        rows["source"] = None
    missing = rows["source"].isna()
    if not missing.any():
        return rows
    if not silver.is_file():
        raise ValueError(f"Gold source missing. Supply --silver-trades or restore {silver}")
    needed = rows.loc[missing]
    if not needed["window_seconds"].eq(60).all():
        raise ValueError("source recovery requires 60-second windows")
    keys = pd.MultiIndex.from_frame(needed[KEY]).unique()
    totals = []
    cols = ["symbol", "exchange", "event_ts_us", "source"]
    for batch in pq.ParquetFile(silver).iter_batches(batch_size=131072, columns=cols):
        t = batch.to_pandas()
        t["window_start_ts_us"] = t.pop("event_ts_us") // MINUTE_US * MINUTE_US
        t["source"] = t["source"].fillna("unknown")
        counts = t.groupby([*KEY, "source"]).size().unstack(fill_value=0)
        if "ALL" in needed["exchange"].values:
            agg = counts.groupby(level=["symbol", "window_start_ts_us"]).sum().reset_index()
            agg["exchange"] = "ALL"
            counts = pd.concat([counts, agg.set_index(KEY)])
        totals.append(counts.loc[counts.index.isin(keys)])
    if not totals or not any(len(part) for part in totals):
        raise ValueError("no Silver trades match Gold minutes")
    counts = pd.concat(totals).groupby(level=KEY).sum().fillna(0)
    counts = counts.reindex(pd.MultiIndex.from_frame(needed[KEY]), fill_value=0)
    inferred = counts.idxmax(axis=1)
    valid = ((counts > 0).sum(axis=1) == 1) & inferred.isin(SOURCES)
    valid &= counts.sum(axis=1).eq(needed["trade_count"].to_numpy())
    if not valid.all():
        raise ValueError(
            f"{int((~valid).sum())} unresolved Gold windows: missing, mixed, unknown or inconsistent Silver trades"
        )
    rows.loc[missing, "source"] = inferred.to_numpy()
    return rows


def recover_spark(gold, read_silver):
    """Per-exchange Gold minutes. Skip Silver completely for already tagged rows."""
    from pyspark.sql import functions as sf

    if "source" not in gold.columns:
        gold = gold.withColumn("source", sf.lit(None).cast("string"))
    elif gold.where("source IS NULL").isEmpty():
        return gold
    missing = gold.where("source IS NULL")
    keys = missing.select(*KEY).distinct()
    minute = sf.col("event_ts_us") - sf.pmod(sf.col("event_ts_us"), sf.lit(MINUTE_US))
    counts = (
        read_silver()
        .withColumn("window_start_ts_us", minute)
        .join(keys, KEY, "left_semi")
        .groupBy(*KEY)
        .agg(
            sf.count("*").alias("_count"),
            sf.count("source").alias("_known"),
            sf.min("source").alias("_lo"),
            sf.max("source").alias("_hi"),
        )
    )
    repaired = missing.join(counts, KEY, "left")
    valid = (
        (sf.col("_count") == sf.col("trade_count"))
        & (sf.col("_known") == sf.col("_count"))
        & (sf.col("_lo") == sf.col("_hi"))
        & sf.col("_lo").isin(*SOURCES)
    )
    if not repaired.where(~sf.coalesce(valid, sf.lit(False))).isEmpty():
        raise ValueError(
            "unresolved Gold windows: missing, mixed, unknown or inconsistent Silver trades"
        )
    return gold.where("source IS NOT NULL").unionByName(
        repaired.withColumn("source", sf.col("_lo")).select(*gold.columns)
    )


def add_input_options(parser):
    parser.add_argument(
        "--source",
        choices=("auto", *SOURCES),
        default="auto",
        help="auto selects history in a mixed file and anomaly detection in a live-only file",
    )
    parser.add_argument(
        "--silver-trades", type=Path, help="legacy Silver trades.parquet for missing source"
    )


def select_input(frame, args):
    """Filter before deduplication. Never classify an untagged file by its filename."""
    from cg_ml.training import dataset as ds

    rows = frame.loc[
        (frame.exchange == args.exchange)
        & (frame.window_seconds == 60)
        & frame.is_complete.eq(True)
    ]
    silver = args.silver_trades or args.features.parent.parent / "silver/trades.parquet"
    rows = recover_local(rows, silver)
    if not rows.source.isin(SOURCES).all():
        raise ValueError("unknown source in training input")
    counts = {s: int(n) for s, n in rows.source.value_counts().items()}
    source = args.source
    if source == "auto":
        source = "live" if set(counts) == {"live"} else "binance_vision"
    selected = rows.loc[rows.source == source]
    if selected.empty:
        raise ValueError(f"no complete 60-second windows for {args.exchange} source={source}")
    if "computed_at_ts_us" in selected:
        selected = selected.sort_values("computed_at_ts_us", kind="stable")
    return ds.prepare(selected, args.exchange), source, counts
