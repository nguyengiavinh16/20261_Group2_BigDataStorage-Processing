"""Reference taint propagation, PageRank, wallet risk scoring, and O4 subgraph extraction (BAT-09).

Preserves propagate_taint and hops_from_seeds exact signatures/semantics for unit-test parity,
and adds compute_wallet_risk, extract_wallet_subgraph, and sync_wallet_risk_to_redis.
"""

from __future__ import annotations

import json
from collections import defaultdict, deque
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from typing import Any

from cryptoguard_common.timeutil import now_us


@dataclass(frozen=True)
class Edge:
    src: str
    dst: str
    total_usd: float
    tx_count: int = 1
    first_ts_us: int | None = None
    last_ts_us: int | None = None


def propagate_taint(
    edges: list[tuple[str, str, float]],
    seeds: set[str],
    *,
    decay: float = 0.5,
    max_hops: int = 3,
    exchange_wallets: frozenset[str] = frozenset(),
) -> dict[str, float]:
    """edges: (src, dst, usd). Returns taint for every node with taint > 0."""
    incoming: dict[str, list[tuple[str, float]]] = defaultdict(list)
    total_in: dict[str, float] = defaultdict(float)
    for src, dst, usd in edges:
        if usd <= 0 or src == dst:
            continue
        incoming[dst].append((src, usd))
        total_in[dst] += usd

    taint = {s: 1.0 for s in seeds}
    for _ in range(max_hops):
        nxt = dict(taint)
        for v, ins in incoming.items():
            if v in seeds:
                continue
            acc = sum(taint.get(u, 0.0) * usd for u, usd in ins if u not in exchange_wallets)
            if acc > 0:
                nxt[v] = min(1.0, decay * acc / total_in[v])
        taint = nxt
    return {k: v for k, v in taint.items() if v > 0}


def hops_from_seeds(
    edges: list[tuple[str, str, float]],
    seeds: set[str],
    *,
    max_hops: int = 3,
    exchange_wallets: frozenset[str] = frozenset(),
) -> dict[str, int]:
    out: dict[str, list[str]] = defaultdict(list)
    for src, dst, usd in edges:
        if usd > 0 and src != dst:
            out[src].append(dst)
    dist = {s: 0 for s in seeds}
    queue = deque(seeds)
    while queue:
        u = queue.popleft()
        if dist[u] >= max_hops or (u in exchange_wallets and u not in seeds):
            continue
        for v in out[u]:
            if v not in dist:
                dist[v] = dist[u] + 1
                queue.append(v)
    return dist


def compute_pagerank(
    nodes: Iterable[str],
    edges: Iterable[tuple[str, str, float]],
    damping: float = 0.85,
    max_iter: int = 20,
) -> dict[str, float]:
    node_list = sorted(set(nodes))
    n = len(node_list)
    if n == 0:
        return {}
    out_sum: dict[str, float] = defaultdict(float)
    in_edges: dict[str, list[tuple[str, float]]] = defaultdict(list)
    for s, d, w in edges:
        if s != d and w > 0:
            out_sum[s] += w
            in_edges[d].append((s, w))

    pr = {u: 1.0 / n for u in node_list}
    base = (1.0 - damping) / n
    for _ in range(max_iter):
        dangling = sum(pr[u] for u in node_list if out_sum[u] == 0.0) / n
        nxt = {}
        for v in node_list:
            acc = sum(pr[u] * (w / out_sum[u]) for u, w in in_edges.get(v, ()))
            nxt[v] = base + damping * (acc + dangling)
        pr = nxt
    return pr


def _parse_edge(raw: Edge | tuple[str, str, float] | Mapping[str, Any]) -> Edge:
    if isinstance(raw, Edge):
        return raw
    if isinstance(raw, Mapping):
        return Edge(
            src=str(raw["src"]).strip().lower(),
            dst=str(raw["dst"]).strip().lower(),
            total_usd=float(raw.get("total_usd", 0.0)),
            tx_count=int(raw.get("tx_count", 1)),
            first_ts_us=raw.get("first_ts_us"),
            last_ts_us=raw.get("last_ts_us"),
        )
    return Edge(src=str(raw[0]).strip().lower(), dst=str(raw[1]).strip().lower(), total_usd=float(raw[2]))


def compute_wallet_risk(
    edges: Iterable[Edge | tuple[str, str, float] | Mapping[str, Any]],
    seeds: Mapping[str, float | Mapping[str, Any]],
    exchange_wallets: Iterable[str] = (),
    *,
    max_hops: int = 4,
    decay: float = 0.5,
    reference_ts_us: int | None = None,
) -> list[dict[str, Any]]:
    """Compute WalletRisk rows (taint, hops, PageRank, fan_in/fan_out, age, velocity)."""
    seed_conf: dict[str, float] = {}
    seed_sources: dict[str, list[str]] = {}
    for k, v in seeds.items():
        addr = k.strip().lower()
        if isinstance(v, Mapping):
            seed_conf[addr] = max(0.0, min(1.0, float(v.get("confidence", 1.0))))
            srcs = v.get("sources") or ([v["source"]] if v.get("source") else ["seed"])
            seed_sources[addr] = sorted({str(s) for s in srcs if s})
        else:
            seed_conf[addr] = max(0.0, min(1.0, float(v)))
            seed_sources[addr] = ["seed"]

    exch_set = frozenset(w.strip().lower() for w in exchange_wallets if w and w.strip())
    parsed = [_parse_edge(e) for e in edges]
    pair_usd: dict[tuple[str, str], float] = defaultdict(float)
    in_senders: dict[str, set[str]] = defaultdict(set)
    out_receivers: dict[str, set[str]] = defaultdict(set)
    in_usd: dict[str, float] = defaultdict(float)
    out_usd: dict[str, float] = defaultdict(float)
    first_seen: dict[str, int] = {}
    last_seen: dict[str, int] = {}
    nodes: set[str] = set(seed_conf.keys()) | set(exch_set)
    max_edge_ts: int | None = None

    for e in parsed:
        if not e.src or not e.dst or e.src == e.dst or e.total_usd <= 0:
            continue
        pair_usd[(e.src, e.dst)] += e.total_usd
        in_senders[e.dst].add(e.src)
        out_receivers[e.src].add(e.dst)
        in_usd[e.dst] += e.total_usd
        out_usd[e.src] += e.total_usd
        nodes.update((e.src, e.dst))
        for t_val in (e.first_ts_us, e.last_ts_us):
            if t_val is not None:
                max_edge_ts = t_val if max_edge_ts is None else max(max_edge_ts, t_val)
                for w in (e.src, e.dst):
                    if w not in first_seen or t_val < first_seen[w]:
                        first_seen[w] = t_val
                    if w not in last_seen or t_val > last_seen[w]:
                        last_seen[w] = t_val

    compact = [(s, d, usd) for (s, d), usd in pair_usd.items()]
    taint_map = propagate_taint(compact, set(seed_conf), decay=decay, max_hops=max_hops, exchange_wallets=exch_set)
    hop_map = hops_from_seeds(compact, set(seed_conf), max_hops=max_hops, exchange_wallets=exch_set)
    pr_map = compute_pagerank(nodes, compact)
    max_pr = max(pr_map.values(), default=0.0)
    ref_us = reference_ts_us if reference_ts_us is not None else max_edge_ts
    computed_us = now_us()

    rows: list[dict[str, Any]] = []
    for addr in sorted(nodes):
        is_seed = addr in seed_conf
        is_exch = addr in exch_set and not is_seed
        taint_val = seed_conf[addr] if is_seed else taint_map.get(addr, 0.0)
        if is_exch:
            risk = 0.0
        elif is_seed:
            risk = seed_conf[addr]
        else:
            pr_norm = (pr_map.get(addr, 0.0) / max_pr) if max_pr > 0 else 0.0
            risk = min(1.0, max(taint_val, 0.85 * taint_val + 0.15 * pr_norm if taint_val > 0 else 0.0))

        f_ts = first_seen.get(addr)
        l_ts = last_seen.get(addr)
        age_hours = round(max(0.0, (ref_us - f_ts) / 3_600_000_000.0), 4) if (ref_us and f_ts) else 0.0
        tot_in, tot_out = in_usd.get(addr, 0.0), out_usd.get(addr, 0.0)
        pass_ratio = (min(tot_in, tot_out) / max(tot_in, 1.0)) if tot_in > 0 else 0.0
        span_h = max(0.05, (l_ts - f_ts) / 3_600_000_000.0) if (f_ts and l_ts and l_ts >= f_ts) else 1.0
        fwd_vel = round((min(tot_in, tot_out) / span_h) * pass_ratio, 2)

        rows.append(
            {
                "address": addr,
                "chain": "eth",
                "risk_score": round(risk, 6),
                "taint_score": round(taint_val, 6),
                "hops_to_nearest_bad": hop_map.get(addr),
                "nearest_bad_address": next(iter(seed_conf)) if hop_map.get(addr) is not None and seed_conf else None,
                "label_sources": seed_sources.get(addr, []),
                "is_exchange_wallet": addr in exch_set,
                "pagerank": round(pr_map.get(addr, 0.0), 8),
                "fan_in": len(in_senders.get(addr, ())),
                "fan_out": len(out_receivers.get(addr, ())),
                "total_in_usd": round(tot_in, 4),
                "total_out_usd": round(tot_out, 4),
                "first_seen_ts_us": f_ts,
                "last_seen_ts_us": l_ts,
                "wallet_age_hours": age_hours,
                "forwarding_velocity": fwd_vel,
                "computed_at_ts_us": computed_us,
            }
        )
    return rows


def extract_wallet_subgraph(
    edges: Iterable[Edge | tuple[str, str, float] | Mapping[str, Any]],
    wallet_risk_map: Mapping[str, Mapping[str, Any]],
    center_address: str,
    max_hops: int = 2,
    max_nodes: int = 40,
) -> dict[str, Any]:
    """Extract neighborhood subgraph around center_address for O4 graph investigation."""
    center = center_address.strip().lower()
    pair_agg: dict[tuple[str, str], tuple[float, int]] = {}
    for raw in edges:
        e = _parse_edge(raw)
        if not e.src or not e.dst or e.src == e.dst or e.total_usd <= 0:
            continue
        pu, pc = pair_agg.get((e.src, e.dst), (0.0, 0))
        pair_agg[(e.src, e.dst)] = (pu + e.total_usd, pc + e.tx_count)

    adj: dict[str, list[tuple[str, str, float, int]]] = defaultdict(list)
    for (s, d), (usd, cnt) in pair_agg.items():
        adj[s].append((s, d, usd, cnt))
        adj[d].append((s, d, usd, cnt))

    visited: dict[str, int] = {center: 0}
    queue: deque[str] = deque([center])
    while queue and len(visited) < max_nodes:
        cur = queue.popleft()
        if visited[cur] >= max_hops:
            continue
        for s, d, _usd, _cnt in sorted(adj.get(cur, ()), key=lambda x: x[2], reverse=True):
            other = d if s == cur else s
            if other not in visited:
                visited[other] = visited[cur] + 1
                queue.append(other)
                if len(visited) >= max_nodes:
                    break

    nodes_out: list[dict[str, Any]] = []
    for addr, hop in sorted(visited.items(), key=lambda kv: (kv[1], kv[0])):
        info = wallet_risk_map.get(addr, {})
        score = float(info.get("risk_score", 0.0) or 0.0)
        is_exch = bool(info.get("is_exchange_wallet", info.get("is_exchange", False)))
        hops_bad = info.get("hops_to_nearest_bad", info.get("hops_to_bad"))
        role = (
            "target"
            if addr == center
            else "bad_seed"
            if hops_bad == 0 or score >= 0.99
            else "exchange"
            if is_exch
            else "risky_hop"
            if score >= 0.3
            else "neighbor"
        )
        nodes_out.append(
            {
                "address": addr,
                "risk_score": round(score, 4),
                "role": role,
                "hop_from_center": hop,
                "is_exchange": is_exch,
                "hops_to_bad": hops_bad,
            }
        )

    sub_edges = [
        {"src": s, "dst": d, "total_usd": round(usd, 2), "tx_count": cnt}
        for (s, d), (usd, cnt) in sorted(pair_agg.items(), key=lambda kv: kv[1][0], reverse=True)
        if s in visited and d in visited
    ]
    return {
        "center": center,
        "nodes": nodes_out,
        "edges": sub_edges,
        "related_wallets": [n["address"] for n in nodes_out if n["address"] != center],
    }


def format_redis_wallet_risk_hash(row: Mapping[str, Any]) -> dict[str, str]:
    hops = row.get("hops_to_nearest_bad", row.get("hops_to_bad"))
    return {
        "risk_score": f"{float(row['risk_score']):.6f}",
        "score": f"{float(row['risk_score']):.6f}",
        "hops": "" if hops is None else str(int(hops)),
        "nearest_bad": str(row.get("nearest_bad_address") or row.get("nearest_bad") or ""),
        "sources": json.dumps(list(row.get("label_sources") or row.get("sources") or [])),
        "updated_at_ts_us": str(row.get("computed_at_ts_us") or now_us()),
    }


def sync_wallet_risk_to_redis(
    risk_rows: Iterable[Mapping[str, Any]],
    edges: Iterable[Edge | tuple[str, str, float] | Mapping[str, Any]],
    redis_client: Any,
    min_risk_to_push: float = 0.1,
    ttl_seconds: int = 7 * 86400,
) -> int:
    rows_list = list(risk_rows)
    risk_map = {str(r["address"]).lower(): r for r in rows_list}
    edges_list = list(edges)
    pushed = 0
    for row in rows_list:
        addr = str(row["address"]).lower()
        score = float(row.get("risk_score", 0.0) or 0.0)
        is_exch = bool(row.get("is_exchange_wallet", row.get("is_exchange", False)))
        if score < min_risk_to_push and not is_exch:
            continue
        h_key = f"wallet_risk:{addr}"
        redis_client.hset(h_key, mapping=format_redis_wallet_risk_hash(row))
        if ttl_seconds > 0:
            redis_client.expire(h_key, ttl_seconds)
        if score >= min_risk_to_push:
            subgraph = extract_wallet_subgraph(edges_list, risk_map, addr, max_hops=2, max_nodes=30)
            redis_client.set(f"wallet_neighbors:{addr}", json.dumps(subgraph), ex=ttl_seconds)
        pushed += 1
    return pushed
