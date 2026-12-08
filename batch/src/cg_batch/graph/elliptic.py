"""Validate the graph algorithm (cg_batch.graph.taint) on the Elliptic Bitcoin dataset (BAT-10).

    PYTHONPATH=batch/src python -m cg_batch.graph.elliptic --dir data/raw/elliptic --out data/raw/elliptic/report.json
    ... --direction both --max-hops 6     # sensitivity runs (results in batch/README.md, BAT-10)

Data: Kaggle "ellipticco/elliptic-data-set" (login required, downloaded by hand; not redistributable).
Checked on the 2026-11-30 download: 46,564 labelled transactions (4,545 illicit), 234,355 edges, 49 time steps.
Files read:
- elliptic_txs_classes.csv   txId,class   class '1' = illicit, '2' = licit, 'unknown'
- elliptic_txs_edgelist.csv  txId1,txId2  directed payment flow between transactions
- elliptic_txs_features.csv  (no header) column 2 = time_step 1..49 — only the first two columns are used.

Protocol (edges only link transactions of the same time step, so each step is its own graph):
for every time step and repetition, reveal `reveal` (default 30 %) of the illicit nodes as seeds, hide the rest;
score every other labelled node and compare to its true class.
- taint: propagate_taint(edges with weight 1, seeds, decay, max_hops) — the production algorithm, USD → 1.
- hops: 1 / (1 + hops_from_seeds), 0 if unreachable within max_hops.
- baselines: degree (in + out) and random.
- direction: forward = edges as published (production taint follows money downstream), reverse = upstream,
  both = undirected. coverage = share of hidden illicit nodes with taint > 0.
Metrics: ROC AUC (Mann-Whitney, ties = 0.5) and precision@k (k = number of hidden illicit nodes), pooled over
steps (each step's ranking is evaluated separately, then averaged weighted by its hidden illicit count).
"""

import argparse
import csv
import json
import random
from collections import defaultdict
from collections.abc import Iterable, Mapping
from pathlib import Path

from cg_batch.graph.taint import hops_from_seeds, propagate_taint

CLASSES = "elliptic_txs_classes.csv"
EDGES = "elliptic_txs_edgelist.csv"
FEATURES = "elliptic_txs_features.csv"


def roc_auc(scores: list[float], labels: list[int]) -> float | None:
    """Probability that a random positive outranks a random negative (ties count 0.5); None if one class."""
    pairs = sorted(zip(scores, labels, strict=True))
    n_pos = sum(labels)
    n_neg = len(labels) - n_pos
    if n_pos == 0 or n_neg == 0:
        return None
    rank_sum, i = 0.0, 0
    while i < len(pairs):
        j = i
        while j < len(pairs) and pairs[j][0] == pairs[i][0]:
            j += 1
        avg_rank = (i + 1 + j) / 2  # 1-based average rank of the tie group
        rank_sum += avg_rank * sum(lbl for _, lbl in pairs[i:j])
        i = j
    return (rank_sum - n_pos * (n_pos + 1) / 2) / (n_pos * n_neg)


def precision_at_k(scores: list[float], labels: list[int], k: int) -> float | None:
    if k <= 0:
        return None
    ranked = sorted(zip(scores, labels, strict=True), key=lambda x: -x[0])[:k]
    return sum(lbl for _, lbl in ranked) / k


def load(dir_: Path) -> tuple[dict[str, int], dict[str, int], list[tuple[str, str]]]:
    """(class per labelled txId: 1 illicit / 0 licit, time_step per txId, edges)."""
    with open(dir_ / CLASSES, newline="", encoding="utf-8") as f:
        classes = {
            r["txId"]: 1 if r["class"] == "1" else 0
            for r in csv.DictReader(f)
            if r["class"] in ("1", "2")
        }
    steps = {}
    with open(dir_ / FEATURES, newline="", encoding="utf-8") as f:
        for row in csv.reader(f):
            steps[row[0]] = int(float(row[1]))
    with open(dir_ / EDGES, newline="", encoding="utf-8") as f:
        edges = [(r["txId1"], r["txId2"]) for r in csv.DictReader(f)]
    return classes, steps, edges


def scores_for_step(
    nodes: Iterable[str],
    edges: list[tuple[str, str]],
    seeds: set[str],
    *,
    decay: float,
    max_hops: int,
    rng: random.Random,
) -> dict[str, dict[str, float]]:
    weighted = [(s, d, 1.0) for s, d in edges]
    taint = propagate_taint(weighted, seeds, decay=decay, max_hops=max_hops)
    hops = hops_from_seeds(weighted, seeds, max_hops=max_hops)
    degree: dict[str, int] = defaultdict(int)
    for s, d in edges:
        degree[s] += 1
        degree[d] += 1
    return {
        n: {
            "taint": taint.get(n, 0.0),
            "hops": 1.0 / (1 + hops[n]) if n in hops else 0.0,
            "degree": float(degree[n]),
            "random": rng.random(),
        }
        for n in nodes
    }


DIRECTIONS = ("forward", "reverse", "both")


def oriented(edges: list[tuple[str, str]], direction: str) -> list[tuple[str, str]]:
    if direction == "forward":
        return list(edges)
    if direction == "reverse":
        return [(d, s) for s, d in edges]
    if direction == "both":
        return list(edges) + [(d, s) for s, d in edges]
    raise ValueError(f"direction must be one of {DIRECTIONS}")


def evaluate(
    classes: Mapping[str, int],
    steps: Mapping[str, int],
    edges: list[tuple[str, str]],
    *,
    direction: str = "forward",
    reveal: float = 0.3,
    repeats: int = 5,
    decay: float = 0.5,
    max_hops: int = 3,
    seed: int = 7,
) -> dict:
    rng = random.Random(seed)
    n_edges = len(edges)
    edges = oriented(edges, direction)
    by_step: dict[int, list[tuple[str, str]]] = defaultdict(list)
    for s, d in edges:
        if steps.get(s) is not None and steps.get(s) == steps.get(d):
            by_step[steps[s]].append((s, d))
    labelled_by_step: dict[int, list[str]] = defaultdict(list)
    for tx, _ in sorted(classes.items()):
        if tx in steps:
            labelled_by_step[steps[tx]].append(tx)

    methods = ("taint", "hops", "degree", "random")
    acc = {m: {"auc": 0.0, "p_at_k": 0.0, "w": 0} for m in methods}
    reached = hidden_illicit = 0
    per_step = []
    for step in sorted(labelled_by_step):
        nodes = labelled_by_step[step]
        illicit = sorted(n for n in nodes if classes[n] == 1)
        if len(illicit) < 4:
            continue
        for _ in range(repeats):
            revealed = set(rng.sample(illicit, max(1, round(reveal * len(illicit)))))
            hidden = [n for n in nodes if n not in revealed]
            labels = [classes[n] for n in hidden]
            k = sum(labels)
            sc = scores_for_step(
                hidden, by_step[step], revealed, decay=decay, max_hops=max_hops, rng=rng
            )
            row = {"time_step": step, "seeds": len(revealed), "hidden_illicit": k}
            hidden_illicit += k
            reached += sum(1 for n in hidden if classes[n] == 1 and sc[n]["taint"] > 0)
            for m in methods:
                s = [sc[n][m] for n in hidden]
                auc, p = roc_auc(s, labels), precision_at_k(s, labels, k)
                row[m] = {"auc": auc, "p_at_k": p}
                if auc is not None and p is not None:
                    acc[m]["auc"] += auc * k
                    acc[m]["p_at_k"] += p * k
                    acc[m]["w"] += k
            per_step.append(row)
    summary = {
        m: {
            "auc": round(v["auc"] / v["w"], 4) if v["w"] else None,
            "precision_at_k": round(v["p_at_k"] / v["w"], 4) if v["w"] else None,
        }
        for m, v in acc.items()
    }
    return {
        "protocol": {
            "direction": direction,
            "reveal": reveal,
            "repeats": repeats,
            "decay": decay,
            "max_hops": max_hops,
            "seed": seed,
        },
        "nodes_labelled": len(classes),
        "illicit": sum(classes.values()),
        "edges": n_edges,
        "coverage": round(reached / hidden_illicit, 4) if hidden_illicit else None,
        "summary": summary,
        "per_step": per_step,
    }


def main(argv: list[str] | None = None) -> None:
    p = argparse.ArgumentParser(description="Elliptic validation of the taint algorithm (BAT-10)")
    p.add_argument("--dir", required=True, type=Path)
    p.add_argument("--out", type=Path, default=None)
    p.add_argument("--reveal", type=float, default=0.3)
    p.add_argument("--repeats", type=int, default=5)
    p.add_argument("--direction", choices=DIRECTIONS, default="forward")
    p.add_argument("--max-hops", type=int, default=3)
    p.add_argument("--decay", type=float, default=0.5)
    args = p.parse_args(argv)
    report = evaluate(
        *load(args.dir),
        direction=args.direction,
        reveal=args.reveal,
        repeats=args.repeats,
        decay=args.decay,
        max_hops=args.max_hops,
    )
    text = json.dumps(report, indent=2)
    if args.out:
        args.out.write_text(text, encoding="utf-8")
    print(json.dumps({"coverage": report["coverage"], **report["summary"]}, indent=2))


if __name__ == "__main__":
    main()
