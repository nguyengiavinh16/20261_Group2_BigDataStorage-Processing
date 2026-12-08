"""Subgraph and path to the nearest bad wallet (MLS-07). Pure logic; edges come from a callback.

Same semantics as R4's hops (cg_batch.graph.taint): money flows bad wallet → address, only edges with
usd > 0 and src != dst, and exchange wallets are never intermediate nodes.
"""

from __future__ import annotations

from collections.abc import Callable, Iterable


def upstream_graph(
    address: str,
    *,
    hops: int,
    edges_into: Callable[[list[str]], Iterable[dict]],
    exchanges_among: Callable[[list[str]], set[str]],
    target: str | None = None,
    max_nodes: int = 200,
) -> dict:
    """BFS against the money flow from `address`.

    Returns {"nodes", "edges", "path", "truncated"}; path is [target, ..., address] or None.
    """
    depth = {address: 0}
    toward: dict[str, str] = {}  # node -> next node on a shortest route to `address`
    edges: dict[tuple[str, str], float] = {}
    exchanges = exchanges_among([address])
    frontier, truncated = [address], False
    for level in range(1, hops + 1):
        if not frontier:
            break
        totals: dict[tuple[str, str], float] = {}
        for e in edges_into(frontier):  # one row per token: sum them
            if e["src"] != e["dst"] and (e["total_usd"] or 0) > 0:
                key = (e["src"], e["dst"])
                totals[key] = totals.get(key, 0.0) + e["total_usd"]
        new: list[str] = []
        # target first so it survives the node cap, then largest flows
        for (src, dst), usd in sorted(
            totals.items(), key=lambda kv: (kv[0][0] != target, -kv[1], kv[0])
        ):
            if src not in depth:
                if len(depth) >= max_nodes and src != target:
                    truncated = True
                    continue
                depth[src], toward[src] = level, dst
                new.append(src)
            edges[(src, dst)] = usd
        found = exchanges_among(new) if new else set()
        exchanges |= found
        frontier = sorted(n for n in new if n not in found)

    path = None
    if target in depth:
        path = [target]
        while path[-1] != address:
            path.append(toward[path[-1]])
    return {
        "nodes": [
            {"address": a, "depth": d, "is_exchange_wallet": a in exchanges}
            for a, d in sorted(depth.items(), key=lambda kv: (kv[1], kv[0]))
        ],
        "edges": [{"src": s, "dst": d, "total_usd": u} for (s, d), u in sorted(edges.items())],
        "path": path,
        "truncated": truncated,
    }
