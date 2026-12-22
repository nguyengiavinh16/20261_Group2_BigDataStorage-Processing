"""Gold and replay input adapters. Event-time boundaries are UTC and end-exclusive."""

from datetime import date, timedelta

from cg_ml.mllib import spec
from cg_ml.training.provenance import recover_spark
from cryptoguard_common.timeutil import iso_to_us

KEYS = ["domain", "symbol", "exchange", "window_start_ts_us"]
GOLD_SOURCE_COLS = [
    "symbol", "exchange", "window_seconds", "window_start_ts_us", "trade_count", "volume_usd",
    "open", "high", "low", "close", "vwap", "price_change_pct", "taker_buy_ratio", "volume_z",
    "baseline_volume_usd", "is_complete",
]  # fmt: skip


def day_us(day: date) -> int:
    return iso_to_us(day.isoformat())


def read_table(spark, cfg, name, snapshot=None):
    if snapshot is not None:
        return spark.read.parquet(str(snapshot / (name.replace(".", "/") + ".parquet")))
    return spark.table(f"{cfg['iceberg']['catalog_name']}.{name}")


def load_events(spark, cfg: dict, synthetic: list[str], as_of: date | None = None, snapshot=None):
    """P6 may publish confirmed live events as a view with the pump_cases columns."""
    from pyspark.sql import functions as sf

    plan = spec.Plan.from_config(cfg)
    events = {}

    def add(frame, domain=None):
        valid = frame.where(sf.col("has_trade_data").cast("boolean"))
        if as_of:
            valid = valid.where(sf.col("announce_ts_us").cast("long") < day_us(as_of) + spec.DAY_US)
        verdict = sf.col("label") if domain == "live" and "label" in frame.columns else sf.lit(1)
        for r in valid.select(
            "pump_id", "symbol", "exchange", "announce_ts_us", "source", verdict.alias("verdict")
        ).toLocalIterator():
            if not r.pump_id or not r.symbol or r.announce_ts_us is None:
                raise ValueError("incomplete pump event")
            if r.exchange not in (*plan.exchanges, None, "", "ALL"):
                continue
            origin = domain or ("live" if r.source in ("manual", "analyst") else "gold")
            if origin in ("gold", "live") and r.source == "synthetic":
                raise ValueError("synthetic events require a separate replay directory")
            if r.verdict not in (0, 1) or (
                not r.verdict and int(r.announce_ts_us) % spec.MINUTE_US
            ):
                raise ValueError(f"invalid review or unaligned negative minute {r.pump_id}")
            event = spec.Event(
                r.pump_id,
                r.symbol,
                r.exchange,
                int(r.announce_ts_us),
                r.source,
                origin,
                bool(r.verdict),
            )
            if events.setdefault((origin, r.pump_id), event) != event:
                raise ValueError(f"conflicting event {r.pump_id}")

    add(read_table(spark, cfg, "gold.pump_cases", snapshot))
    if plan.analyst_table:
        add(spark.table(plan.analyst_table), "live")
    for path in synthetic:
        add(spark.read.csv(f"{path}/labels.csv", header=True), f"synthetic:{path}")
    return list(events.values())


def load_rows(
    spark,
    cfg: dict,
    plan: spec.Plan,
    as_of: date,
    synthetic: list[str],
    events=None,
    snapshot=None,
    live_only=False,
):
    """Keep the rolling window plus bounded, actually available historical pump days."""
    from pyspark.sql import Window
    from pyspark.sql import functions as sf

    start, end = plan.window(as_of)
    lo, hi = day_us(start), day_us(end) + spec.DAY_US
    ts = sf.col("window_start_ts_us")
    usable = (
        (sf.col("window_seconds") == 60)
        & sf.col("exchange").isin(*plan.exchanges)
        & sf.col("is_complete")
    )
    if events is None:
        events = load_events(spark, cfg, synthetic, as_of, snapshot)
    gold = read_table(spark, cfg, "gold.symbol_features_1m", snapshot).where(usable & (ts < hi))
    older = {
        (e.symbol, e.announce_ts_us // spec.DAY_US)
        for e in events
        if e.domain == "gold" and e.announce_ts_us < lo and not live_only and plan.history_days
    }
    rows = gold.where(ts >= lo)
    if older:
        days = spark.createDataFrame(sorted(older), "symbol string, day long")
        history = (
            gold.where(ts < lo)
            .withColumn("day", sf.floor(ts / spec.DAY_US))
            .join(sf.broadcast(days), ["symbol", "day"], "left_semi")
            .drop("day")
        )
        rows = rows.unionByName(history)

    def silver():
        trades = read_table(spark, cfg, "silver.trades", snapshot)
        return trades.where((sf.col("event_ts_us") < hi) & sf.col("exchange").isin(*plan.exchanges))

    rows = recover_spark(rows, silver).where(sf.col("source").isin("live", "binance_vision"))
    if older:
        history = rows.where((ts < lo) & (sf.col("source") == "binance_vision")).withColumn(
            "day", sf.floor(ts / spec.DAY_US)
        )
        available = (
            history.select("day").distinct().orderBy(sf.desc("day")).limit(plan.history_days)
        )
        rows = rows.where(ts >= lo).unionByName(
            history.join(sf.broadcast(available), "day", "left_semi").drop("day")
        )
    if live_only:
        rows = rows.where("source='live'")
    rows = rows.withColumn("domain", sf.when(sf.col("source") == "live", "live").otherwise("gold"))
    cols = [*GOLD_SOURCE_COLS, "computed_at_ts_us", "source", "domain"]
    rows = rows.select(*cols)
    for path in synthetic:
        replay = (
            spark.read.json(f"{path}/features.jsonl")
            .where(usable & (ts >= lo) & (ts < hi))
            .withColumn("domain", sf.lit(f"synthetic:{path}"))
            .withColumn("source", sf.lit("synthetic"))
        )
        rows = rows.unionByName(replay.select(*cols))
    order = Window.partitionBy(*KEYS).orderBy(sf.desc("computed_at_ts_us"))
    return rows.withColumn("_rn", sf.row_number().over(order)).where("_rn=1").drop("_rn")


def feature_frame(rows):
    """Preserve keys for inference. All derived features use the same SQL as training."""
    from pyspark.sql import functions as sf

    return rows.withColumns({k: sf.expr(v) for k, v in spec.FEATURE_SQL.items()})


def label_and_split(spark, rows, events, plan: spec.Plan, as_of: date | None = None):
    from pyspark.sql import functions as sf

    if "source" not in rows.columns:
        rows = rows.withColumn(
            "source",
            sf.when(sf.col("domain").startswith("synthetic:"), "synthetic")
            .when(sf.col("domain") == "live", "live")
            .otherwise("binance_vision"),
        )
    ts = sf.col("window_start_ts_us")
    if as_of:
        cutoff = day_us(as_of - timedelta(days=plan.holdout_days - 1))
    else:
        days = [r[0] for r in rows.select(sf.to_date(sf.timestamp_micros(ts))).distinct().collect()]
        cutoff = spec.holdout_cutoff_us(days, plan)
    end = cutoff + plan.holdout_days * spec.DAY_US
    feats = feature_frame(rows.where(ts < end)).select(
        *KEYS, "source", "trade_count", *spec.FEATURE_COLUMNS
    )
    ev = spark.createDataFrame(
        [
            (e.domain, e.symbol, e.exchange or "ALL", e.announce_ts_us, e.pump_id, e.is_pump)
            for e in events
            if e.announce_ts_us < end
        ],
        "e_domain string, e_symbol string, e_exchange string, announce long, pump_id string, pump boolean",
    )
    d = ts - sf.col("announce")
    near = d.between(
        -plan.ambiguous_before_min * spec.MINUTE_US, plan.ambiguous_after_min * spec.MINUTE_US
    )
    pos = d.between(-plan.label_before_min * spec.MINUTE_US, plan.label_after_min * spec.MINUTE_US)
    joined = feats.join(
        sf.broadcast(ev),
        (sf.col("domain") == sf.col("e_domain"))
        & (sf.col("symbol") == sf.col("e_symbol"))
        & ((sf.col("e_exchange") == "ALL") | (sf.col("exchange") == sf.col("e_exchange")))
        & ((sf.col("pump") & near) | (~sf.col("pump") & (d == 0))),
        "left",
    )
    # Remove support of a boundary event from the opposite split, including ambiguous minutes.
    cross = (ts >= cutoff) != (sf.col("announce") >= cutoff)
    grouped = joined.groupBy(*feats.columns).agg(
        sf.collect_set(sf.when(sf.col("pump"), sf.col("pump_id"))).alias("matches"),
        sf.max((~sf.col("pump")).cast("int")).alias("reviewed"),
        sf.collect_set(sf.when(pos & sf.col("pump"), sf.col("pump_id"))).alias("positives"),
        sf.max(cross.cast("int")).alias("cross"),
    )
    split = (
        sf.when(sf.col("cross") == 1, None)
        .when(ts >= cutoff, "test")
        .when(ts < cutoff - plan.purge_min * spec.MINUTE_US, "train")
    )
    label = sf.when(sf.size("positives") > 0, 1.0).when(
        (sf.size("matches") == 0) & ((sf.col("source") != "live") | (sf.col("reviewed") == 1)), 0.0
    )
    return grouped.withColumn("split", split).withColumn("label", label).drop(
        "cross", "reviewed"
    ), cutoff
