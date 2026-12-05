"""Validate multi-hop taint vs 1-hop baseline on Elliptic or synthetic AML graph (O3)."""

from __future__ import annotations

import argparse
import json
import random
from collections.abc import Iterable, Mapping
from pathlib import Path
from typing import Any

from cg_batch.graph.taint import Edge, compute_wallet_risk
from cryptoguard_common.timeutil import now_us, us_to_iso


def _auc_metrics(y_true: list[int], y_score: list[float]) -> tuple[float, float]:
    if not y_true or sum(y_true) == 0 or sum(y_true) == len(y_true):
        return 0.5, 0.0
    try:
        from sklearn.metrics import average_precision_score, roc_auc_score  # type: ignore[import-untyped]

        return round(float(roc_auc_score(y_true, y_score)), 4), round(
            float(average_precision_score(y_true, y_score)), 4
        )
    except Exception:
        paired = sorted(zip(y_score, y_true), key=lambda kv: kv[0], reverse=True)
        pos_tot = sum(y_true)
        neg_tot = len(y_true) - pos_tot
        tp = fp = 0
        roc = pr = prev_fpr = prev_tpr = prev_rec = 0.0
        for _score, label in paired:
            if label == 1:
                tp += 1
            else:
                fp += 1
            tpr, fpr = tp / pos_tot, fp / neg_tot
            prec = tp / (tp + fp)
            roc += (fpr - prev_fpr) * (tpr + prev_tpr) * 0.5
            pr += (tpr - prev_rec) * prec
            prev_fpr, prev_tpr, prev_rec = fpr, tpr, tpr
        return round(roc, 4), round(pr, 4)


def _precision_at_k(y_true: list[int], y_score: list[float], k: int) -> float:
    if not y_true or k <= 0:
        return 0.0
    ranked = sorted(zip(y_score, y_true), key=lambda kv: kv[0], reverse=True)[:k]
    return round(sum(lbl for _, lbl in ranked) / len(ranked), 4)


def evaluate_taint_on_graph(
    edges: Iterable[Edge | tuple[str, str, float]],
    seed_bad: Mapping[str, float],
    ground_truth_bad: set[str],
    eval_nodes: Iterable[str],
    exchange_wallets: Iterable[str] = (),
    max_hops: int = 4,
    decay: float = 0.5,
) -> dict[str, Any]:
    edge_list = list(edges)
    rows = compute_wallet_risk(
        edge_list, seed_bad, exchange_wallets=exchange_wallets, max_hops=max_hops, decay=decay
    )
    risk_by_node = {str(r["address"]): r for r in rows}
    seed_keys = {k.lower() for k in seed_bad}
    one_hop = {
        (e.dst if isinstance(e, Edge) else str(e[1]).lower())
        for e in edge_list
        if (e.src if isinstance(e, Edge) else str(e[0]).lower()) in seed_keys
    }
    eval_list = [n.lower() for n in eval_nodes if n.lower() not in seed_keys]
    y_true = [1 if n.lower() in {g.lower() for g in ground_truth_bad} else 0 for n in eval_list]
    taint_scores = [float(risk_by_node.get(n, {}).get("risk_score", 0.0)) for n in eval_list]
    base_scores = [1.0 if n in one_hop else 0.0 for n in eval_list]
    t_roc, t_pr = _auc_metrics(y_true, taint_scores)
    b_roc, b_pr = _auc_metrics(y_true, base_scores)
    return {
        "evaluated_at": us_to_iso(now_us()),
        "eval_nodes": len(eval_list),
        "positive_nodes": sum(y_true),
        "taint_multihop": {
            "roc_auc": t_roc,
            "pr_auc": t_pr,
            "precision_at_10": _precision_at_k(y_true, taint_scores, 10),
            "precision_at_25": _precision_at_k(y_true, taint_scores, 25),
        },
        "baseline_1hop": {
            "roc_auc": b_roc,
            "pr_auc": b_pr,
            "precision_at_10": _precision_at_k(y_true, base_scores, 10),
            "precision_at_25": _precision_at_k(y_true, base_scores, 25),
        },
        "beats_baseline_roc_auc": t_roc > b_roc,
        "beats_baseline_pr_auc": t_pr > b_pr,
    }


def generate_demo_aml_graph(seed: int = 42) -> tuple[list[Edge], dict[str, float], set[str], list[str], list[str]]:
    rng = random.Random(seed)
    edges: list[Edge] = []
    seed_bad: dict[str, float] = {}
    gt_bad: set[str] = set()
    eval_nodes: list[str] = []
    exchanges = ["ex_binance", "ex_coinbase"]
    for i in range(15):
        s, h1, h2, h3 = f"bad_seed_{i}", f"hop1_{i}", f"hop2_{i}", f"hop3_{i}"
        seed_bad[s] = 1.0
        gt_bad.update((h1, h2, h3))
        eval_nodes.extend((h1, h2, h3))
        edges.extend(
            [
                Edge(s, h1, 50_000.0),
                Edge(h1, h2, 40_000.0),
                Edge(h2, h3, 30_000.0),
                Edge(h3, exchanges[i % 2], 25_000.0),
            ]
        )
    for j in range(60):
        u = f"clean_{j}"
        v = f"clean_{(j + 1) % 60}"
        eval_nodes.append(u)
        edges.append(Edge(u, v, rng.uniform(500.0, 5_000.0)))
    return edges, seed_bad, gt_bad, eval_nodes, exchanges


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--demo", action="store_true")
    parser.add_argument("--out", default="reports/elliptic_validation.json")
    args = parser.parse_args()
    edges, seeds, gt_bad, eval_nodes, exs = generate_demo_aml_graph()
    rep = evaluate_taint_on_graph(edges, seeds, gt_bad, eval_nodes, exchange_wallets=exs)
    out = Path(args.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(rep, indent=2), encoding="utf-8")


if __name__ == "__main__":
    main()
