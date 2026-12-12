"""silver.onchain_transfers + silver.labels -> gold.wallet_edges, gold.wallet_risk (+ Redis/Mongo export) (BAT-08/09)."""

from __future__ import annotations

import argparse
import re
import time
from collections import defaultdict, deque
from collections.abc import Iterable, Mapping
from datetime import date, timedelta
from typing import Any

from cg_batch.bronze_store import validate_date_str
from cg_batch.exports import (
    export_exchange_wallets_to_redis,
    export_wallet_risk_to_mongo,
    export_wallet_risk_to_redis,
    get_mongo_collection,
    get_redis_client,
    load_exchange_wallets,
)
from cg_batch.graph.taint import hops_from_seeds, propagate_taint
from cg_batch.spark_session import get_spark
from cryptoguard_common.config import load_config
from cryptoguard_common.contracts import validate
from cryptoguard_common.log import get_logger, log_kv
from cryptoguard_common.timeutil import US_PER_SECOND, iso_to_us

log = get_logger("cg_batch.jobs.wallet_graph")

_ADDR_RE = re.compile(r"^0x[0-9a-f]{40}$")
_BAD_WALLET_LABELS = frozenset({"sanctioned", "scam", "phishing", "illicit", "mixer"})
_VALID_BAD_SOURCES = frozenset({"ofac", "darklist", "opensanctions", "manual"})
_EXCHANGE_WALLET_RISK_CAP = 0.3


def _norm_addr(addr: Any) -> str | None:
    if not isinstance(addr, str):
        return None
    clean = addr.strip().lower()
    return clean if _ADDR_RE.match(clean) else None


def _norm_bad_source(src: Any) -> str:
    s = str(src or "").strip().lower()
    return s if s in _VALID_BAD_SOURCES else "manual"


def aggregate_wallet_edges(
    transfers: Iterable[Mapping[str, Any]],
    *,
    as_of_date: str,
) -> list[dict[str, Any]]:
    """Aggregate confirmed on-chain transfers into cg.gold.wallet_edges rows."""
    d = validate_date_str(as_of_date)
    grouped: dict[tuple[str, str, str], dict[str, Any]] = {}

    for tr in transfers:
        if str(tr.get("status") or "").lower() != "confirmed":
            continue
        src = _norm_addr(tr.get("from_address"))
        dst = _norm_addr(tr.get("to_address"))
        if not src or not dst or src == dst:
            continue
        token = str(tr.get("token_symbol") or "").strip()
        usd = tr.get("amount_usd")
        if not token or usd is None or isinstance(usd, bool) or float(usd) <= 0:
            continue
        ts_us = int(tr["block_ts_us"])
        usd_f = float(usd)
        key = (src, dst, token)
        if key not in grouped:
            grouped[key] = {
                "src": src,
                "dst": dst,
                "token_symbol": token,
                "total_usd": usd_f,
                "tx_count": 1,
                "first_ts_us": ts_us,
                "last_ts_us": ts_us,
                "as_of_date": d,
            }
        else:
            agg = grouped[key]
            agg["total_usd"] += usd_f
            agg["tx_count"] += 1
            agg["first_ts_us"] = min(agg["first_ts_us"], ts_us)
            agg["last_ts_us"] = max(agg["last_ts_us"], ts_us)

    return sorted(grouped.values(), key=lambda e: (e["src"], e["dst"], e["token_symbol"]))


def compute_pagerank(
    edges: Iterable[tuple[str, str, float]],
    *,
    damping: float = 0.85,
    iterations: int = 20,
) -> dict[str, float]:
    """Deterministic unweighted PageRank over directed wallet edges."""
    nodes: set[str] = set()
    out_adj: dict[str, set[str]] = defaultdict(set)
    in_adj: dict[str, set[str]] = defaultdict(set)
    for src, dst, usd in edges:
        if usd <= 0 or src == dst:
            continue
        nodes.add(src)
        nodes.add(dst)
        out_adj[src].add(dst)
        in_adj[dst].add(src)

    if not nodes:
        return {}

    n = len(nodes)
    ranks = dict.fromkeys(nodes, 1.0 / n)
    base = (1.0 - damping) / n
    for _ in range(iterations):
        dangling_sum = sum(ranks[u] for u in nodes if not out_adj[u])
        nxt: dict[str, float] = {}
        for v in nodes:
            in_sum = sum(ranks[u] / len(out_adj[u]) for u in in_adj[v])
            nxt[v] = base + damping * (in_sum + dangling_sum / n)
        ranks = nxt
    return ranks


def _nearest_bad_trace(
    edges: list[tuple[str, str, float]],
    seed_sources: Mapping[str, str],
    *,
    max_hops: int,
    exchange_wallets: frozenset[str],
) -> dict[str, tuple[int, str, str]]:
    """Deterministic BFS matching cg_batch.graph.taint.hops_from_seeds."""
    out: dict[str, list[str]] = defaultdict(list)
    for src, dst, usd in edges:
        if usd > 0 and src != dst:
            out[src].append(dst)
    for src in out:
        out[src].sort()

    seeds = sorted(seed_sources)
    info: dict[str, tuple[int, str, str]] = {
        s: (0, s, seed_sources[s]) for s in seeds
    }
    queue = deque(seeds)
    while queue:
        u = queue.popleft()
        hop, root_addr, root_src = info[u]
        if hop >= max_hops or (u in exchange_wallets and u not in seed_sources):
            continue
        for v in out[u]:
            if v not in info:
                info[v] = (hop + 1, root_addr, root_src)
                queue.append(v)
    return info


def compute_wallet_risk(
    edges: Iterable[Mapping[str, Any]],
    labels: Iterable[Mapping[str, Any]],
    *,
    as_of_date: str,
    computed_at_ts_us: int,
    exchange_wallets_set: frozenset[str] | None = None,
    decay: float = 0.5,
    max_hops: int = 3,
) -> list[dict[str, Any]]:
    """Compute validated WalletRisk v1 records from aggregated edges and point-in-time labels."""
    d = validate_date_str(as_of_date)
    as_of_end_ts_us = iso_to_us(f"{d}T23:59:59.999999Z")
    ex_wallets = (
        exchange_wallets_set
        if exchange_wallets_set is not None
        else frozenset(load_exchange_wallets("eth").keys())
    )

    direct_labels: dict[str, list[tuple[str, float]]] = defaultdict(list)
    for lbl in labels:
        if str(lbl.get("entity_type") or "").lower() != "wallet":
            continue
        if str(lbl.get("label") or "").lower() not in _BAD_WALLET_LABELS:
            continue
        addr = _norm_addr(lbl.get("entity_id"))
        if not addr:
            continue
        v_from = lbl.get("valid_from_ts_us")
        v_to = lbl.get("valid_to_ts_us")
        if v_from is not None and int(v_from) > as_of_end_ts_us:
            continue
        if v_to is not None and as_of_end_ts_us >= int(v_to):
            continue
        src = str(lbl.get("source") or "manual").strip().lower()
        conf = float(lbl.get("confidence") if lbl.get("confidence") is not None else 1.0)
        direct_labels[addr].append((src, max(0.0, min(1.0, conf))))

    edge_tuples: list[tuple[str, str, float]] = []
    fan_in_peers: dict[str, set[str]] = defaultdict(set)
    fan_out_peers: dict[str, set[str]] = defaultdict(set)
    total_in: dict[str, float] = defaultdict(float)
    total_out: dict[str, float] = defaultdict(float)
    first_seen: dict[str, int] = {}
    last_seen: dict[str, int] = {}
    all_nodes: set[str] = set(direct_labels.keys())

    for e in edges:
        src = _norm_addr(e.get("src"))
        dst = _norm_addr(e.get("dst"))
        if not src or not dst or src == dst:
            continue
        usd = float(e.get("total_usd") or 0.0)
        if usd <= 0:
            continue
        edge_tuples.append((src, dst, usd))
        all_nodes.add(src)
        all_nodes.add(dst)
        fan_out_peers[src].add(dst)
        fan_in_peers[dst].add(src)
        total_out[src] += usd
        total_in[dst] += usd

        f_ts = e.get("first_ts_us")
        l_ts = e.get("last_ts_us")
        for node in (src, dst):
            if f_ts is not None:
                f_i = min(int(f_ts), int(computed_at_ts_us))
                first_seen[node] = f_i if node not in first_seen else min(first_seen[node], f_i)
            if l_ts is not None:
                l_i = min(int(l_ts), int(computed_at_ts_us))
                last_seen[node] = l_i if node not in last_seen else max(last_seen[node], l_i)

    seeds = set(direct_labels.keys())
    seed_sources = {
        addr: _norm_bad_source(sorted(items, key=lambda it: (-it[1], it[0]))[0][0])
        for addr, items in direct_labels.items()
    }

    taint_map = propagate_taint(
        edge_tuples,
        seeds,
        decay=decay,
        max_hops=max_hops,
        exchange_wallets=ex_wallets,
    )
    hops_map = hops_from_seeds(
        edge_tuples,
        seeds,
        max_hops=max_hops,
        exchange_wallets=ex_wallets,
    )
    nearest_map = _nearest_bad_trace(
        edge_tuples,
        seed_sources,
        max_hops=max_hops,
        exchange_wallets=ex_wallets,
    )
    pr_map = compute_pagerank(edge_tuples)

    records: list[dict[str, Any]] = []
    for addr in sorted(all_nodes):
        lbl_items = direct_labels.get(addr, [])
        label_sources = sorted({src for src, _ in lbl_items})
        label_score = max((conf for _, conf in lbl_items), default=0.0)
        taint_score = min(1.0, max(0.0, float(taint_map.get(addr, 0.0))))
        is_ex = addr in ex_wallets
        risk_score = min(1.0, max(label_score, taint_score))
        if is_ex:
            risk_score = min(risk_score, _EXCHANGE_WALLET_RISK_CAP)

        hops = hops_map.get(addr)
        nearest_info = nearest_map.get(addr)
        nearest_addr = nearest_info[1] if (hops is not None and nearest_info) else None
        nearest_src = nearest_info[2] if (hops is not None and nearest_info) else None

        rec = {
            "schema_version": "1.0",
            "address": addr,
            "chain": "eth",
            "risk_score": round(risk_score, 6),
            "taint_score": round(taint_score, 6),
            "hops_to_nearest_bad": hops,
            "nearest_bad_address": nearest_addr,
            "nearest_bad_source": nearest_src,
            "label_sources": label_sources,
            "is_exchange_wallet": is_ex,
            "pagerank": round(pr_map[addr], 8) if addr in pr_map else 0.0,
            "fan_in": len(fan_in_peers.get(addr, ())),
            "fan_out": len(fan_out_peers.get(addr, ())),
            "total_in_usd": round(total_in.get(addr, 0.0), 4),
            "total_out_usd": round(total_out.get(addr, 0.0), 4),
            "first_seen_ts_us": first_seen.get(addr),
            "last_seen_ts_us": last_seen.get(addr),
            "as_of_date": d,
            "computed_at_ts_us": int(computed_at_ts_us),
        }
        validate(rec, "wallet_risk.v1")
        records.append(rec)

    return records


def run_wallet_graph(
    date_str: str,
    *,
    window_days: int = 30,
    decay: float = 0.5,
    max_hops: int = 3,
    export_redis: bool = True,
    export_mongo: bool = True,
    cfg: dict | None = None,
) -> dict[str, Any]:
    from pyspark.sql import functions as F  # noqa: N812

    t0 = time.monotonic()
    c = cfg or load_config()
    d = validate_date_str(date_str)
    end_d = date.fromisoformat(d)
    start_d = (end_d - timedelta(days=max(1, int(window_days)) - 1)).isoformat()
    spark = get_spark(f"cg-wallet-graph-{d}", c)

    transfers_df = spark.sql(
        f"""
        SELECT from_address, to_address, token_symbol, amount_usd, block_ts_us, status
        FROM cg.silver.onchain_transfers
        WHERE status = 'confirmed'
          AND to_date(block_ts) BETWEEN DATE '{start_d}' AND DATE '{d}'
        """
    )
    transfer_rows = [r.asDict() for r in transfers_df.collect()]
    edge_rows = aggregate_wallet_edges(transfer_rows, as_of_date=d)

    if edge_rows:
        edf = spark.createDataFrame(edge_rows).withColumn(
            "as_of_date", F.to_date(F.col("as_of_date"))
        )
        edf.createOrReplaceTempView("_stg_gold_wallet_edges")
        spark.sql(
            """
            MERGE INTO cg.gold.wallet_edges AS t
            USING _stg_gold_wallet_edges AS s
            ON t.src = s.src
               AND t.dst = s.dst
               AND t.token_symbol = s.token_symbol
               AND t.as_of_date = s.as_of_date
            WHEN MATCHED THEN UPDATE SET *
            WHEN NOT MATCHED THEN INSERT *
            """
        )

    labels_df = spark.sql(
        """
        SELECT entity_type, entity_id, label, source, confidence, valid_from_ts_us, valid_to_ts_us
        FROM cg.silver.labels
        WHERE entity_type = 'wallet'
        """
    )
    label_rows = [r.asDict() for r in labels_df.collect()]

    computed_at = max(int(time.time() * US_PER_SECOND), iso_to_us(f"{d}T23:59:59.999999Z"))
    ex_map = load_exchange_wallets("eth")
    risk_rows = compute_wallet_risk(
        edge_rows,
        label_rows,
        as_of_date=d,
        computed_at_ts_us=computed_at,
        exchange_wallets_set=frozenset(ex_map.keys()),
        decay=decay,
        max_hops=max_hops,
    )

    if risk_rows:
        iceberg_risk = [
            {k: v for k, v in r.items() if k != "schema_version"} for r in risk_rows
        ]
        rdf = spark.createDataFrame(iceberg_risk).withColumn(
            "as_of_date", F.to_date(F.col("as_of_date"))
        )
        rdf.createOrReplaceTempView("_stg_gold_wallet_risk")
        spark.sql(
            """
            MERGE INTO cg.gold.wallet_risk AS t
            USING _stg_gold_wallet_risk AS s
            ON t.address = s.address AND t.as_of_date = s.as_of_date
            WHEN MATCHED THEN UPDATE SET *
            WHEN NOT MATCHED THEN INSERT *
            """
        )

    redis_risk_count = 0
    redis_ex_count = 0
    if export_redis:
        rc = get_redis_client(c)
        redis_ex_count = export_exchange_wallets_to_redis(ex_map, rc)
        redis_risk_count = export_wallet_risk_to_redis(risk_rows, rc)

    mongo_count = 0
    if export_mongo and risk_rows:
        coll = get_mongo_collection("wallet_risk", c)
        mongo_count = export_wallet_risk_to_mongo(risk_rows, coll)

    summary = {
        "job": "wallet_graph",
        "date": d,
        "transfers_in": len(transfer_rows),
        "edges_out": len(edge_rows),
        "wallets_out": len(risk_rows),
        "redis_risk_exported": redis_risk_count,
        "redis_exchange_exported": redis_ex_count,
        "mongo_exported": mongo_count,
        "duration_s": round(time.monotonic() - t0, 3),
    }
    log_kv(log, 20, "wallet_graph complete", **summary)
    return summary


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Build cg.gold.wallet_edges & cg.gold.wallet_risk")
    parser.add_argument("--date", required=True, help="UTC as_of_date YYYY-MM-DD")
    parser.add_argument("--window-days", type=int, default=30)
    parser.add_argument("--no-redis", action="store_true", help="Skip Redis exports")
    parser.add_argument("--no-mongo", action="store_true", help="Skip MongoDB export")
    args = parser.parse_args(argv)
    run_wallet_graph(
        args.date,
        window_days=args.window_days,
        export_redis=not args.no_redis,
        export_mongo=not args.no_mongo,
    )


if __name__ == "__main__":
    main()
