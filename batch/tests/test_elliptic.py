import random

import pytest

from cg_batch.graph import elliptic


def test_roc_auc_and_precision():
    assert elliptic.roc_auc([0.9, 0.8, 0.1, 0.2], [1, 1, 0, 0]) == 1.0
    assert elliptic.roc_auc([0.1, 0.2, 0.9, 0.8], [1, 1, 0, 0]) == 0.0
    assert elliptic.roc_auc([0.5, 0.5, 0.5, 0.5], [1, 0, 1, 0]) == 0.5  # ties
    assert elliptic.roc_auc([1, 2], [1, 1]) is None
    assert elliptic.precision_at_k([0.9, 0.8, 0.7], [1, 0, 1], 2) == 0.5
    assert elliptic.precision_at_k([0.9], [1], 0) is None


def write_dataset(tmp_path, steps=3, per_step=40, illicit=10, seed=1):
    """Illicit transactions pay each other (a laundering chain), licit ones form a separate random graph."""
    rng = random.Random(seed)
    classes, features, edges = ["txId,class"], [], ["txId1,txId2"]
    for step in range(1, steps + 1):
        bad = [f"b{step}_{i}" for i in range(illicit)]
        good = [f"g{step}_{i}" for i in range(per_step)]
        for i, tx in enumerate(bad):
            classes.append(f"{tx},1")
            if i:
                edges.append(f"{bad[i - 1]},{tx}")
        for tx in good:
            classes.append(f"{tx},2")
            edges.append(f"{tx},{rng.choice(good)}")
        for tx in [*bad, *good, f"u{step}"]:
            features.append(f"{tx},{step}.0,0.1,0.2")
        classes.append(f"u{step},unknown")
        edges.append(f"u{step},{bad[0]}")
    (tmp_path / elliptic.CLASSES).write_text("\n".join(classes) + "\n", encoding="utf-8")
    (tmp_path / elliptic.FEATURES).write_text("\n".join(features) + "\n", encoding="utf-8")
    (tmp_path / elliptic.EDGES).write_text("\n".join(edges) + "\n", encoding="utf-8")


def test_load_and_evaluate_taint_beats_random(tmp_path):
    write_dataset(tmp_path)
    classes, steps, edges = elliptic.load(tmp_path)
    assert len(classes) == 3 * 50 and sum(classes.values()) == 30  # unknown left out
    assert steps["b2_0"] == 2
    report = elliptic.evaluate(classes, steps, edges, reveal=0.3, repeats=3)
    s = report["summary"]
    # downstream of the revealed seeds the chain is found; the random baseline stays near 0.5
    assert s["taint"]["auc"] > 0.8 and s["taint"]["precision_at_k"] == 1.0
    assert abs(s["random"]["auc"] - 0.5) < 0.1
    assert len(report["per_step"]) == 9
    assert report["per_step"][0]["seeds"] == 3


def test_main_writes_report(tmp_path, capsys):
    write_dataset(tmp_path, steps=1)
    out = tmp_path / "report.json"
    elliptic.main(["--dir", str(tmp_path), "--out", str(out), "--repeats", "1"])
    assert out.exists() and '"taint"' in capsys.readouterr().out


def test_evaluate_skips_steps_with_too_few_illicit(tmp_path):
    write_dataset(tmp_path, steps=1, illicit=3)
    report = elliptic.evaluate(*elliptic.load(tmp_path), repeats=1)
    assert report["per_step"] == [] and report["summary"]["taint"]["auc"] is None


def test_direction_changes_what_taint_reaches(tmp_path):
    write_dataset(tmp_path, steps=2)
    data = elliptic.load(tmp_path)
    fwd = elliptic.evaluate(*data, repeats=2)
    both = elliptic.evaluate(*data, direction="both", repeats=2)
    assert fwd["protocol"]["direction"] == "forward" and fwd["edges"] == both["edges"]
    assert 0 < fwd["coverage"] <= both["coverage"] <= 1
    assert elliptic.oriented([("a", "b")], "reverse") == [("b", "a")]
    with pytest.raises(ValueError):
        elliptic.oriented([], "sideways")
