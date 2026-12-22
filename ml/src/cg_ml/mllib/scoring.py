"""Distributed Spark scoring, shared by holdout evaluation and the R4 consumer."""

from cg_ml.mllib import spec
from cg_ml.mllib.data import feature_frame


def distance(centres):
    """Euclidean distance in the fitted scaler's coordinates, with no Python UDF."""
    from pyspark.ml.functions import vector_to_array
    from pyspark.sql import functions as sf

    x = vector_to_array("features")
    distances = [sf.sqrt(sum((x[i] - float(v)) ** 2 for i, v in enumerate(c))) for c in centres]
    return sf.least(*distances) if len(distances) > 1 else distances[0]


def score_features(model, features, bundle):
    from pyspark.ml.functions import vector_to_array
    from pyspark.sql import functions as sf

    out = model.transform(features).withColumn(
        "pump_probability", vector_to_array("probability")[1]
    )
    return (
        out.withColumn("anomaly_distance", distance(bundle["centres"]))
        .withColumn("pump_alert", sf.col("pump_probability") >= bundle["threshold"])
        .withColumn("anomaly_alert", sf.col("anomaly_distance") > bundle["distance_cut"])
    )


def score_gold(model, rows, bundle):
    """Input is the complete one-minute Gold frame, before FEATURE_SQL projection."""
    from pyspark.sql import functions as sf

    valid = rows.where(
        (sf.col("window_seconds") == 60)
        & sf.col("is_complete")
        & sf.col("exchange").isin(*bundle["exchanges"])
    )
    return score_features(model, feature_frame(valid), bundle)


def prepare_holdout(data, events, cutoff, plan):
    """Only assess events with actual positive support on the holdout."""
    from pyspark.sql import functions as sf

    test = data.where("split='test'")
    covered = {
        (r.domain, r.id)
        for r in test.select("domain", sf.explode("positives").alias("id")).distinct().collect()
    }
    eligible = [
        e
        for e in events
        if e.is_pump
        and cutoff <= e.announce_ts_us < cutoff + plan.holdout_days * spec.DAY_US
        and (e.domain, e.pump_id) in covered
    ]
    return test, eligible


def _alert_metrics(scored, events, flags):
    """Aggregate all minutes on executors. Only per-event hits reach the driver."""
    from pyspark.sql import functions as sf

    live = sf.col("source") == "live"
    day = sf.floor(sf.col("window_start_ts_us") / spec.DAY_US)
    control = ~live | (sf.col("label") == 0)
    # The same pump_id can occur in different replay runs.
    by_domain = {}
    for e in events:
        by_domain.setdefault(e.domain, []).append(e.pump_id)
    ids = sf.array().cast("array<string>")
    for domain, keys in by_domain.items():
        ids = sf.when(sf.col("domain") == domain, sf.array(*[sf.lit(i) for i in keys])).otherwise(
            ids
        )
    scored = scored.withColumn("_hits", sf.array_intersect("matches", ids))
    matched = sf.size("_hits") > 0
    aggs = [
        sf.count("*").alias("rows"),
        sf.countDistinct(sf.when(live, day)).alias("live_days"),
        sf.countDistinct(sf.when(control, day)).alias("control_days"),
    ]
    for name, fired in flags.items():
        for key, predicate in {
            "alerts": fired,
            "matched": fired & matched,
            "assessed": fired & (matched | control),
            "false": fired & ~matched & control,
            "live_unmatched": fired & ~matched & live,
            "live_alerts": fired & live,
        }.items():
            aggs.append(sf.count(sf.when(predicate, 1)).alias(name + key))
    counts = scored.agg(*aggs).first().asDict()
    hits = scored.select(
        "domain",
        "window_start_ts_us",
        sf.explode("_hits").alias("id"),
        *[flag.alias(name + "fired") for name, flag in flags.items()],
    )
    first = (
        hits.groupBy("domain", "id")
        .agg(
            *[
                sf.min(sf.when(sf.col(name + "fired"), sf.col("window_start_ts_us"))).alias(
                    name + "ts"
                )
                for name in flags
            ]
        )
        .collect()
    )
    metrics = {
        "test_rows": float(counts["rows"]),
        "live_days": float(counts["live_days"]),
        "control_days": float(counts["control_days"]),
    }
    if "" in flags:
        top = (
            scored.where(flags[""] & (matched | control))
            .orderBy(
                sf.desc("pump_probability"), "window_start_ts_us", "symbol", "exchange", "domain"
            )
            .limit(10)
            .select(matched.alias("hit"))
            .collect()
        )
        metrics["precision_at_10"] = sum(r.hit for r in top) / len(top) if top else float("nan")
    for name in flags:
        times = {(r.domain, r.id): r[name + "ts"] for r in first if r[name + "ts"] is not None}
        delays = [
            max(0, (times[e.domain, e.pump_id] + spec.MINUTE_US - e.announce_ts_us) / 1e6)
            for e in events
            if (e.domain, e.pump_id) in times
        ]
        metrics.update(
            {
                name + k: v
                for k, v in spec.summarize_alerts(counts, name, len(events), delays).items()
            }
        )
    return metrics


def evaluate(model, test, events, plan, bundle, *, baseline=False):
    """GBT is gated on real observations. Synthetic metrics are reported separately."""
    from pyspark.sql import functions as sf

    if bundle["centres"] and len(bundle["centres"][0]) != len(bundle["features"]):
        raise ValueError("KMeans bundle feature mismatch")
    if bundle["kind"] == "kmeans":
        scored = model.transform(test).withColumn("anomaly_distance", distance(bundle["centres"]))
        scored = scored.withColumn(
            "anomaly_alert", sf.col("anomaly_distance") > bundle["distance_cut"]
        )
        flags = {}
    else:
        scored = score_features(model, test, bundle)
        flags = {"": sf.col("pump_alert")}
    flags["kmeans_"] = sf.col("anomaly_alert")
    if baseline and plan.rule:
        r = plan.rule
        flags["rule_"] = (
            (sf.col("trade_count") >= r["min_trades"])
            & (sf.col("volume_z") >= r["volume_z_min"])
            & (sf.col("price_change_pct") >= r["price_change_pct_min"])
            & (sf.col("taker_buy_ratio") >= r["taker_buy_ratio_min"])
        )
    return evaluate_scored(scored, events, flags)


def evaluate_scored(scored, events, flags):
    """Use identical event matching, domains and PR integration for every compared model."""
    from pyspark.ml.evaluation import BinaryClassificationEvaluator
    from pyspark.sql import functions as sf

    scored = scored.cache()
    try:
        metrics = {
            "real_test_events": float(sum(not e.domain.startswith("synthetic:") for e in events))
        }
        for synthetic in (False, True):
            part = scored.where((sf.col("source") == "synthetic") == synthetic)
            if part.isEmpty():
                continue
            subset = [e for e in events if e.domain.startswith("synthetic:") == synthetic]
            m = _alert_metrics(part, subset, flags)
            if "" in flags:
                labelled = part.where(sf.col("label").isNotNull())
                m["pr_auc"] = float("nan")
                if labelled.select("label").distinct().count() == 2:
                    m["pr_auc"] = BinaryClassificationEvaluator(
                        labelCol="label", rawPredictionCol="rawPrediction", metricName="areaUnderPR"
                    ).evaluate(labelled)
            if not synthetic or "test_rows" not in metrics:
                metrics.update(m)
            if synthetic:
                metrics.update({"synthetic_" + k: v for k, v in m.items()})
        return metrics
    finally:
        scored.unpersist()
