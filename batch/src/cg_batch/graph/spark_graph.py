"""Spark DataFrame version of cg_batch.graph.risk (BAT-08/09): iterative joins, no GraphFrames.

Every function mirrors a reference function and batch/tests/test_graph.py compares both on the same graphs.
GraphFrames is not used: it needs an extra jar per Spark/Scala version (not in the cg-batch image) and the
graph only runs max_hops (3) taint rounds + pagerank_iterations (10) PageRank rounds, which are plain joins.
Each round is localCheckpoint()ed so the lineage stays short.
"""

from cg_batch.graph.risk import CHAIN, DAMPING


def _sf():
    from pyspark.sql import functions as sf

    return sf


def wallet_edges(transfers):
    """silver.onchain_transfers → (src, dst, token_symbol, total_usd, tx_count, first_ts_us, last_ts_us)."""
    sf = _sf()
    return (
        transfers.where(sf.col("status") == "confirmed")
        .groupBy(
            sf.col("from_address").alias("src"),
            sf.col("to_address").alias("dst"),
            "token_symbol",
        )
        .agg(
            sf.sum(sf.coalesce("amount_usd", sf.lit(0.0))).alias("total_usd"),
            sf.count("*").alias("tx_count"),
            sf.min("block_ts_us").alias("first_ts_us"),
            sf.max("block_ts_us").alias("last_ts_us"),
        )
    )


def usd_edges(edges):
    """(src, dst, usd) summed over tokens = risk.usd_edges."""
    sf = _sf()
    return edges.groupBy("src", "dst").agg(
        sf.sum(sf.coalesce("total_usd", sf.lit(0.0))).alias("usd")
    )


def taint(wedges, seeds, exchanges, *, decay: float, max_hops: int):
    """(node, taint) = cg_batch.graph.taint.propagate_taint. seeds/exchanges: one `address` column each."""
    sf = _sf()
    live = wedges.where((sf.col("usd") > 0) & (sf.col("src") != sf.col("dst")))
    total_in = live.groupBy("dst").agg(sf.sum("usd").alias("total_in"))
    spreading = live.join(exchanges.select(sf.col("address").alias("src")), "src", "left_anti")
    seed_nodes = seeds.select(sf.col("address").alias("node")).distinct()
    state = seed_nodes.withColumn("taint", sf.lit(1.0)).localCheckpoint()
    for _ in range(max_hops):
        acc = (
            spreading.join(state.withColumnRenamed("node", "src"), "src")
            .groupBy("dst")
            .agg(sf.sum(sf.col("taint") * sf.col("usd")).alias("acc"))
            .where(sf.col("acc") > 0)
        )
        new = (
            acc.join(total_in, "dst")
            .select(
                sf.col("dst").alias("node"),
                sf.least(sf.lit(1.0), sf.lit(decay) * sf.col("acc") / sf.col("total_in")).alias(
                    "new_taint"
                ),
            )
            .join(seed_nodes, "node", "left_anti")
        )
        state = (
            state.join(new, "node", "full")
            .select("node", sf.coalesce("new_taint", "taint").alias("taint"))
            .localCheckpoint()
        )
    return state.where(sf.col("taint") > 0)


def nearest_bad(wedges, seeds, exchanges, *, max_hops: int):
    """(node, hops, seed) = risk.nearest_seeds: BFS rounds, ties → smallest seed address."""
    sf = _sf()
    seed_nodes = seeds.select(sf.col("address").alias("node")).distinct()
    stoppers = exchanges.select(sf.col("address").alias("src")).join(
        seed_nodes.withColumnRenamed("node", "src"), "src", "left_anti"
    )
    hop_edges = (
        wedges.where((sf.col("usd") > 0) & (sf.col("src") != sf.col("dst")))
        .select("src", "dst")
        .distinct()
        .join(stoppers, "src", "left_anti")
    )
    best = seed_nodes.select("node", sf.lit(0).alias("hops"), sf.col("node").alias("seed"))
    best = best.localCheckpoint()
    frontier = best
    for i in range(1, max_hops + 1):
        reached = (
            frontier.join(hop_edges, frontier["node"] == hop_edges["src"])
            .groupBy(sf.col("dst").alias("node"))
            .agg(sf.min("seed").alias("seed"))
            .join(best.select("node"), "node", "left_anti")
            .select("node", sf.lit(i).alias("hops"), "seed")
            .localCheckpoint()
        )
        best = best.unionByName(reached).localCheckpoint()
        frontier = reached
    return best


def pagerank(wedges, *, iterations: int, damping: float = DAMPING):
    """(node, pagerank) = risk.pagerank (unweighted distinct pairs, dangling mass spread uniformly)."""
    sf = _sf()
    pairs = wedges.where(sf.col("src") != sf.col("dst")).select("src", "dst").distinct().persist()
    nodes = (
        pairs.select(sf.col("src").alias("node"))
        .union(pairs.select(sf.col("dst").alias("node")))
        .distinct()
        .persist()
    )
    n = nodes.count()
    if n == 0:
        return nodes.withColumn("pagerank", sf.lit(None).cast("double"))
    outdeg = pairs.groupBy("src").agg(sf.count("*").alias("outdeg"))
    edges = pairs.join(outdeg, "src").persist()
    pr = nodes.withColumn("pagerank", sf.lit(1.0 / n)).localCheckpoint()
    for _ in range(iterations):
        dangling = (
            pr.join(outdeg.withColumnRenamed("src", "node"), "node", "left_anti")
            .agg(sf.sum("pagerank"))
            .first()[0]
            or 0.0
        )
        contrib = (
            edges.join(pr.withColumnRenamed("node", "src"), "src")
            .groupBy(sf.col("dst").alias("node"))
            .agg(sf.sum(sf.col("pagerank") / sf.col("outdeg")).alias("c"))
        )
        base = (1 - damping) / n + damping * dangling / n
        pr = (
            nodes.join(contrib, "node", "left")
            .select(
                "node",
                (sf.lit(base) + sf.lit(damping) * sf.coalesce("c", sf.lit(0.0))).alias("pagerank"),
            )
            .localCheckpoint()
        )
    pairs.unpersist()
    edges.unpersist()
    return pr


def node_stats(edges):
    """(node, fan_in, fan_out, total_in_usd, total_out_usd, first_seen_ts_us, last_seen_ts_us)."""
    sf = _sf()

    def side(me: str, other: str, prefix: str):
        return edges.groupBy(sf.col(me).alias("node")).agg(
            sf.countDistinct(other).alias(f"fan_{prefix}"),
            sf.sum(sf.coalesce("total_usd", sf.lit(0.0))).alias(f"total_{prefix}_usd"),
            sf.min("first_ts_us").alias(f"first_{prefix}"),
            sf.max("last_ts_us").alias(f"last_{prefix}"),
        )

    both = side("src", "dst", "out").join(side("dst", "src", "in"), "node", "full")
    return both.select(
        "node",
        sf.coalesce("fan_in", sf.lit(0)).alias("fan_in"),
        sf.coalesce("fan_out", sf.lit(0)).alias("fan_out"),
        sf.coalesce("total_in_usd", sf.lit(0.0)).alias("total_in_usd"),
        sf.coalesce("total_out_usd", sf.lit(0.0)).alias("total_out_usd"),
        sf.least("first_in", "first_out").alias("first_seen_ts_us"),
        sf.greatest("last_in", "last_out").alias("last_seen_ts_us"),
    )


def wallet_risk(
    edges,
    labelled,
    exchanges,
    *,
    as_of: str,
    graph_cfg: dict,
    computed_at_ts_us: int,
):
    """gold.wallet_risk rows = risk.wallet_risk_records.

    labelled: (address, label_score, sources array<string>, seed_source) from risk.wallet_labels.
    exchanges: (address, exchange) from contracts/reference/exchange_wallets.csv.
    """
    sf = _sf()
    hops = int(graph_cfg["max_hops"])
    wedges = usd_edges(edges).persist()
    seeds = labelled.where(sf.col("label_score") > 0).select("address")
    ex = exchanges.select("address")
    t = taint(wedges, seeds, ex, decay=float(graph_cfg["decay"]), max_hops=hops)
    near = nearest_bad(wedges, seeds, ex, max_hops=hops)
    pr = pagerank(wedges, iterations=int(graph_cfg["pagerank_iterations"]))
    stats = node_stats(edges)
    nodes = stats.select("node").union(seeds.select(sf.col("address").alias("node"))).distinct()
    seed_src = labelled.select(
        sf.col("address").alias("seed"), sf.col("seed_source").alias("near_src")
    )
    lab = labelled.withColumnRenamed("address", "node")
    is_ex = sf.col("exchange").isNotNull()
    label_score = sf.coalesce("label_score", sf.lit(0.0))
    taint_score = sf.least(sf.lit(1.0), sf.coalesce("taint", sf.lit(0.0)))
    score = sf.when(label_score > 0, label_score).otherwise(taint_score)
    cap = sf.lit(float(graph_cfg["exchange_risk_cap"]))
    out = (
        nodes.join(stats, "node", "left")
        .join(t, "node", "left")
        .join(near, "node", "left")
        .join(pr, "node", "left")
        .join(lab, "node", "left")
        .join(exchanges.withColumnRenamed("address", "node"), "node", "left")
        .join(seed_src, "seed", "left")
    )
    wedges.unpersist()
    return out.select(
        sf.col("node").alias("address"),
        sf.lit(CHAIN).alias("chain"),
        sf.when(is_ex, sf.least(score, cap)).otherwise(score).alias("risk_score"),
        taint_score.alias("taint_score"),
        sf.col("hops").cast("int").alias("hops_to_nearest_bad"),
        sf.col("seed").alias("nearest_bad_address"),
        sf.col("near_src").alias("nearest_bad_source"),
        sf.coalesce("sources", sf.array().cast("array<string>")).alias("label_sources"),
        is_ex.alias("is_exchange_wallet"),
        "pagerank",
        sf.coalesce("fan_in", sf.lit(0)).cast("long").alias("fan_in"),
        sf.coalesce("fan_out", sf.lit(0)).cast("long").alias("fan_out"),
        sf.coalesce("total_in_usd", sf.lit(0.0)).alias("total_in_usd"),
        sf.coalesce("total_out_usd", sf.lit(0.0)).alias("total_out_usd"),
        "first_seen_ts_us",
        "last_seen_ts_us",
        sf.to_date(sf.lit(as_of)).alias("as_of_date"),
        sf.lit(computed_at_ts_us).cast("long").alias("computed_at_ts_us"),
    )
