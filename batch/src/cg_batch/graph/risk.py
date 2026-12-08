"""Wallet graph + risk, single-machine reference (BAT-08/09). The Spark job (cg_batch.graph.spark_graph) must give
the same numbers on the unit-test graphs; formulas are documented in batch/README.md ("Wallet risk formula").

- edges: transfers grouped by (src, dst, token_symbol) → total_usd, tx_count, first/last ts.
- seeds: wallets with a bad label (config graph.seed_labels) valid at the as_of instant.
- taint / hops: cg_batch.graph.taint (USD-weighted haircut, exchange wallets do not propagate).
- nearest bad: fewest hops, ties → smallest seed address (deterministic, same rule in Spark).
- PageRank: unweighted over distinct (src, dst) pairs, damping 0.85, dangling mass spread uniformly.
- risk_score = label_score for labelled seeds, else taint_score; capped at graph.exchange_risk_cap for exchange wallets.
"""

import csv
import json
from collections import defaultdict
from collections.abc import Iterable, Mapping
from datetime import date, timedelta
from functools import lru_cache

from cg_batch.graph.taint import propagate_taint
from cg_batch.labels import day_ts_us
from cryptoguard_common.paths import contracts_dir

SCHEMA_VERSION = "1.0"
CHAIN = "eth"
DAMPING = 0.85
REDIS_TTL_SECONDS = 3 * 24 * 3600
EDGE_FIELDS = ("src", "dst", "token_symbol", "total_usd", "tx_count", "first_ts_us", "last_ts_us")
RISK_FIELDS = (
    "address",
    "chain",
    "risk_score",
    "taint_score",
    "hops_to_nearest_bad",
    "nearest_bad_address",
    "nearest_bad_source",
    "label_sources",
    "is_exchange_wallet",
    "pagerank",
    "fan_in",
    "fan_out",
    "total_in_usd",
    "total_out_usd",
    "first_seen_ts_us",
    "last_seen_ts_us",
)
BAD_SOURCES = frozenset({"ofac", "darklist", "opensanctions", "manual"})  # wallet_risk.v1 enum


@lru_cache(maxsize=1)
def exchange_wallets() -> dict[str, str]:
    """contracts/reference/exchange_wallets.csv → {lowercase address: exchange} (eth rows only)."""
    path = contracts_dir() / "reference" / "exchange_wallets.csv"
    with open(path, newline="", encoding="utf-8") as f:
        return {
            r["address"].strip().lower(): r["exchange"]
            for r in csv.DictReader(f)
            if r["chain"] == CHAIN
        }


def as_of_ts_us(as_of: date | str) -> int:
    """Last microsecond of the as_of day: labels valid at that instant are used."""
    d = date.fromisoformat(as_of) if isinstance(as_of, str) else as_of
    return day_ts_us(d + timedelta(days=1)) - 1


def window_days(as_of: date | str, days: int) -> list[str]:
    d = date.fromisoformat(as_of) if isinstance(as_of, str) else as_of
    return [(d - timedelta(days=i)).isoformat() for i in range(days - 1, -1, -1)]


def is_valid_at(label: Mapping, ts_us: int) -> bool:
    start, end = label.get("valid_from_ts_us"), label.get("valid_to_ts_us")
    return (start is None or start <= ts_us) and (end is None or ts_us < end)


def wallet_labels(labels: Iterable[Mapping], *, ts_us: int, seed_labels: Iterable[str]) -> dict:
    """{address: {"label_score", "sources", "seed_source"}} of wallet labels valid at ts_us.

    label_score / seed_source only count bad labels (seed_labels); `sources` lists every direct label source.
    seed_source = source of the most confident bad label (ties → name order), restricted to the contract enum.
    """
    bad = set(seed_labels)
    out: dict[str, dict] = {}
    for lbl in labels:
        if lbl["entity_type"] != "wallet" or not is_valid_at(lbl, ts_us):
            continue
        cur = out.setdefault(lbl["entity_id"], {"label_score": 0.0, "sources": set(), "best": None})
        cur["sources"].add(lbl["source"])
        if lbl["label"] in bad:
            conf = float(lbl.get("confidence") or 0.0)
            cur["label_score"] = max(cur["label_score"], conf)
            key = (-conf, lbl["source"])
            if cur["best"] is None or key < cur["best"]:
                cur["best"] = key
    return {
        addr: {
            "label_score": v["label_score"],
            "sources": sorted(v["sources"]),
            "seed_source": v["best"][1] if v["best"] and v["best"][1] in BAD_SOURCES else None,
        }
        for addr, v in out.items()
    }


def aggregate_edges(transfers: Iterable[Mapping]) -> list[dict]:
    """silver.onchain_transfers rows (status confirmed) → gold.wallet_edges rows (without as_of_date)."""
    acc: dict[tuple, dict] = {}
    for t in transfers:
        if t.get("status") != "confirmed":
            continue
        key = (t["from_address"], t["to_address"], t["token_symbol"])
        usd = t.get("amount_usd") or 0.0
        ts = t["block_ts_us"]
        e = acc.get(key)
        if e is None:
            acc[key] = dict(zip(EDGE_FIELDS, (*key, usd, 1, ts, ts), strict=True))
        else:
            e["total_usd"] += usd
            e["tx_count"] += 1
            e["first_ts_us"] = min(e["first_ts_us"], ts)
            e["last_ts_us"] = max(e["last_ts_us"], ts)
    return sorted(acc.values(), key=lambda e: (e["src"], e["dst"], e["token_symbol"]))


def usd_edges(edges: Iterable[Mapping]) -> list[tuple[str, str, float]]:
    """(src, dst, usd) summed over tokens: the input of the taint reference."""
    acc: dict[tuple[str, str], float] = defaultdict(float)
    for e in edges:
        acc[(e["src"], e["dst"])] += e["total_usd"] or 0.0
    return [(s, d, usd) for (s, d), usd in sorted(acc.items())]


def nearest_seeds(
    edges: list[tuple[str, str, float]],
    seeds: set[str],
    *,
    max_hops: int,
    exchange_wallets: frozenset[str] = frozenset(),
) -> dict[str, tuple[int, str]]:
    """{node: (hops, nearest seed)}; hops equal taint.hops_from_seeds, ties → smallest seed address."""
    out: dict[str, set[str]] = defaultdict(set)
    for src, dst, usd in edges:
        if usd > 0 and src != dst:
            out[src].add(dst)
    best = {s: (0, s) for s in seeds}
    frontier = dict(best)
    for _ in range(max_hops):
        nxt: dict[str, tuple[int, str]] = {}
        for u, (h, seed) in frontier.items():
            if u in exchange_wallets and u not in seeds:
                continue
            for v in out[u]:
                cand = (h + 1, seed)
                if v not in best and (v not in nxt or cand < nxt[v]):
                    nxt[v] = cand
        best.update(nxt)
        frontier = nxt
    return best


def pagerank(
    edges: Iterable[tuple[str, str, float]], *, iterations: int, damping: float = DAMPING
) -> dict[str, float]:
    pairs = {(s, d) for s, d, _ in edges if s != d}
    nodes = sorted({n for p in pairs for n in p})
    if not nodes:
        return {}
    n = len(nodes)
    outdeg: dict[str, int] = defaultdict(int)
    for s, _ in pairs:
        outdeg[s] += 1
    pr = dict.fromkeys(nodes, 1.0 / n)
    for _ in range(iterations):
        dangling = sum(pr[v] for v in nodes if outdeg[v] == 0)
        nxt = dict.fromkeys(nodes, (1 - damping) / n + damping * dangling / n)
        for s, d in pairs:
            nxt[d] += damping * pr[s] / outdeg[s]
        pr = nxt
    return pr


def risk_score(label_score: float, taint_score: float, *, is_exchange: bool, cap: float) -> float:
    """Seeds (label_score > 0) keep their label confidence: their taint is 1.0 by definition (graph.taint)."""
    score = label_score if label_score > 0 else taint_score
    return min(score, cap) if is_exchange else score


def _node_stats(edges: Iterable[Mapping]) -> dict[str, dict]:
    stats: dict[str, dict] = {}
    for e in edges:
        for addr, side, other in ((e["src"], "out", e["dst"]), (e["dst"], "in", e["src"])):
            s = stats.setdefault(
                addr,
                {
                    "in": set(),
                    "out": set(),
                    "in_usd": 0.0,
                    "out_usd": 0.0,
                    "first": None,
                    "last": None,
                },
            )
            s[side].add(other)
            s[f"{side}_usd"] += e["total_usd"] or 0.0
            first, last = e["first_ts_us"], e["last_ts_us"]
            s["first"] = first if s["first"] is None else min(s["first"], first)
            s["last"] = last if s["last"] is None else max(s["last"], last)
    return stats


def wallet_risk_records(
    edges: list[Mapping],
    labels: Iterable[Mapping],
    *,
    as_of: date | str,
    graph_cfg: Mapping,
    exchanges: Mapping[str, str],
    computed_at_ts_us: int,
) -> list[dict]:
    """The whole BAT-09 computation on one machine: one WalletRisk v1 row per graph node or labelled seed."""
    as_of_str = as_of if isinstance(as_of, str) else as_of.isoformat()
    labelled = wallet_labels(
        labels, ts_us=as_of_ts_us(as_of_str), seed_labels=graph_cfg["seed_labels"]
    )
    seeds = {a for a, v in labelled.items() if v["label_score"] > 0}
    ex = frozenset(exchanges)
    wedges = usd_edges(edges)
    hops = int(graph_cfg["max_hops"])
    taint = propagate_taint(
        wedges, seeds, decay=float(graph_cfg["decay"]), max_hops=hops, exchange_wallets=ex
    )
    near = nearest_seeds(wedges, seeds, max_hops=hops, exchange_wallets=ex)
    pr = pagerank(wedges, iterations=int(graph_cfg["pagerank_iterations"]))
    stats = _node_stats(edges)
    none = {"label_score": 0.0, "sources": [], "seed_source": None}

    out = []
    for addr in sorted(set(stats) | seeds):
        lab = labelled.get(addr, none)
        t = min(1.0, taint.get(addr, 0.0))
        h, seed = near.get(addr, (None, None))
        s = stats.get(addr)
        is_ex = addr in ex
        cap = float(graph_cfg["exchange_risk_cap"])
        out.append(
            {
                "address": addr,
                "chain": CHAIN,
                "risk_score": risk_score(lab["label_score"], t, is_exchange=is_ex, cap=cap),
                "taint_score": t,
                "hops_to_nearest_bad": h,
                "nearest_bad_address": seed,
                "nearest_bad_source": labelled[seed]["seed_source"] if seed else None,
                "label_sources": lab["sources"],
                "is_exchange_wallet": is_ex,
                "pagerank": pr.get(addr),
                "fan_in": len(s["in"]) if s else 0,
                "fan_out": len(s["out"]) if s else 0,
                "total_in_usd": s["in_usd"] if s else 0.0,
                "total_out_usd": s["out_usd"] if s else 0.0,
                "first_seen_ts_us": s["first"] if s else None,
                "last_seen_ts_us": s["last"] if s else None,
                "as_of_date": as_of_str,
                "computed_at_ts_us": computed_at_ts_us,
            }
        )
    return out


def contract_record(row: Mapping) -> dict:
    """gold.wallet_risk row → WalletRisk v1 (Redis value / Mongo document body)."""
    rec = {k: row[k] for k in (*RISK_FIELDS, "computed_at_ts_us")}
    rec["label_sources"] = list(rec["label_sources"] or [])
    as_of = row["as_of_date"]
    rec["as_of_date"] = as_of if isinstance(as_of, str) else as_of.isoformat()
    return {"schema_version": SCHEMA_VERSION, **rec}


def redis_risk_key(address: str) -> str:
    return f"wallet_risk:{address}"


def redis_exchange_key(address: str) -> str:
    return f"exchange_wallet:{address}"


def redis_risk_value(row: Mapping) -> str:
    return json.dumps(contract_record(row), sort_keys=True)
