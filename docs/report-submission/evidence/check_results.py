"""Recalculate the small checks from the supplied extracts with Python 3.11."""
from pathlib import Path
from datetime import datetime
import csv
import io
import json
import math
from collections import Counter, defaultdict
from contextlib import redirect_stdout

import recount_okx

HERE = Path(__file__).resolve().parent


def rows(name):
    with (HERE / name).open(encoding="utf-8", newline="") as stream:
        return list(csv.DictReader(stream))


def main():
    capture = io.StringIO()
    with redirect_stdout(capture):
        recount_okx.main()
    sample = json.loads(capture.getvalue())
    assert sample == json.loads((HERE / "okx-check.json").read_text(encoding="utf8"))
    groups = list(sample["symbols"].values())
    totals = tuple(sum(g[k] for g in groups) for k in ("messages", "fills", "unit_step", "count_aware"))
    assert totals == (105, 144, 34, 0)
    print("OKX items, fills, gaps at unit step, residual gaps", totals)

    bars = rows("gvt-2020-09-17.csv")
    assert len(bars) == 25 and len({r["minute_utc"] for r in bars}) == 25
    for r in bars:
        if int(r["trades"]) == 0:
            assert not r["close_sat"] and not r["open_sat"]
        if r["minute_utc"] in ("17:59", "18:00"):
            move = round(100 * (int(r["close_sat"]) / int(r["open_sat"]) - 1), 2)
            assert (int(r["trades"]), move) == {"17:59": (526, 27.48), "18:00": (1776, -16.36)}[r["minute_utc"]]
            print("GVT", r["minute_utc"], r["trades"], "trades, return", move, "%")

    delays = defaultdict(list)
    for r in rows("simulated-latency.csv"):
        delays[int(r["trial"]), int(r["delay_per_get_ms"])].append(int(r["window_to_alert_ms"]))
    expected = {(1, 0): (8825, 8837), (1, 100): (9749, 9758),
                (2, 0): (9370, 9385), (2, 100): (10349, 10356)}
    assert set(delays) == set(expected)
    for key, times in sorted(delays.items()):
        assert len(times) == 8
        values = [sorted(times)[math.ceil(len(times) * p) - 1] for p in (.5, .95, .99)]
        assert tuple(values[:2]) == expected[key] and values[2] == values[1]
        print("Trial and delay", key, "p50, p95, p99 in ms", values)

    # These rows transcribe Appendix D. They are not raw alert or label records.
    events = rows("weighted-events.csv")
    assert sum(int(r["trades"]) for r in events) == 118820
    assert sum(int(r["features"]) for r in events) == 17042
    count = sum(int(r["pumps"]) for r in events)
    matches = sum(int(r["matched_pumps"]) for r in events)
    first = sorted(int(r["first_delay_s"]) for r in events if r["first_delay_s"] != "")
    assert (len(events), count, matches, first) == (10, 8, 7, [0, 0, 60, 60, 60])
    print("Weighted recall, precision, median delay in seconds", len(first)/len(events), matches/count, first[2])

    labels = rows("announcements.csv")
    calibration, = [r for r in labels if r["role"] == "calibration"]
    assert (calibration["pair"], calibration["announcement_utc"], calibration["source_rows"]) == (
        "GVT-BTC", "2020-09-17T17:59:00.000000Z", "4"
    )
    assert len(labels) == 11
    assert all(r["exchange"] == "binance" and r["announcement_utc"].endswith("Z") for r in labels)
    ids = {(r["pair"], datetime.fromisoformat(r["announcement_utc"]).date().isoformat())
           for r in labels if r["role"] == "evaluation"}
    assert len(ids) == 10 and ids == {(r["pair"], r["date_utc"]) for r in events}
    assert all(0 <= int(r["matched_pumps"]) <= int(r["pumps"]) and
               (int(r["matched_pumps"]) > 0) == bool(r["first_delay_s"]) for r in events)
    print("Calibration and evaluation labels", len(labels) - len(ids), len(ids))

    # Illustrative one-minute windows relative to a label at time zero.
    # The historical alert stream is not part of these examples.
    def score_windows(starts):
        matched = [t for t in starts if -600 <= t <= 1800]
        delay = max(0, min(matched) + 60) if matched else None
        return len(matched), len(starts), delay

    assert score_windows([-300]) == score_windows([-60]) == (1, 1, 0)
    assert score_windows([0, 2700]) == (1, 2, 60)
    assert score_windows([1800]) == (1, 1, 1860)
    assert score_windows([1860]) == (0, 1, None)
    print("Illustrative window matching and delay checks passed")

    trial = rows("partition-replay.csv")
    assert len(trial) == len({r["run_id"] for r in trial}) == 3
    stats = {r["condition"]: tuple(int(r[k]) for k in
             ("partitions", "input_trades", "late_rejects", "features", "all_alerts")) for r in trial}
    assert stats == {"reference": (1, 13120, 0, 3932, 12),
                     "before": (3, 13120, 7157, 1478, 4),
                     "after": (3, 13120, 0, 3932, 12)}
    assert 7157 + 5963 + 0 == stats["after"][1]
    print("Three-partition replay reconciled to reference counts", stats["after"][2:])

    rest = [r for r in events if r["pair"] != "EDO-BTC"]
    assert (sum(bool(r["first_delay_s"]) for r in rest), len(rest)) == (1, 6)
    print("Events reached outside EDO", 1, "of", len(rest))

    def read_json(name):
        return json.loads((HERE / (name + ".json")).read_text(encoding="utf8"))

    history = read_json("history")
    policies = ("populated", "zero_fill", "ema_only")
    assert len(history) == 6
    candidates = []
    for policy in policies:
        trials = {r["pair"]: r for r in history if r["history"] == policy}
        assert set(trials) == {"GVT-BTC", "GTO-BTC"}
        gvt, gto = trials["GVT-BTC"], trials["GTO-BTC"]
        assert gvt["matched"] and gvt["delay"] == 60
        assert not gto["matched"] and gto["delay"] is None
        assert all(r["control_pumps"] == 0 for r in trials.values())
        candidates.append(sum(r["candidates"] for r in trials.values()))
    assert candidates == [143, 270, 46]
    for pair in ("GVT-BTC", "GTO-BTC"):
        assert len({(r["volume"], r["price"], r["buy"], r["n"])
                    for r in history if r["pair"] == pair}) == 1
    print("Volume candidates in active, zero-filled, EMA histories", candidates)

    parity = read_json("feature-parity")
    assert [r["windows"] for r in parity] == [1962, 662]
    assert all(r["raw_match"] and not r["missing_in_flink"] and not r["extra_in_flink"]
               and not r["duplicate_gold_keys"] for r in parity)
    assert parity[0]["full_match"] and not parity[0]["field_errors"]
    assert parity[1]["field_errors"] == {"volume_z": 68, "baseline_volume_usd": 68}
    # The two fields describe the same discrepant rows in this comparison.
    raw = sum(r["windows"] for r in parity)
    full = raw - sum(r["field_errors"].get("volume_z", 0) for r in parity)
    assert (raw, full) == (2624, 2556)
    print("Raw matches and scored matches", raw, full)

    retry = read_json("retry")
    assert len(retry) == 2
    for r in retry:
        assert (r["writes"], r["decisions"], r["missing"], r["duplicate_deliveries"]) == (5, 4, 0, 1)
    cases = {r["guarded"]: (r["unique_ids"], r["r5_case_counts"]) for r in retry}
    assert cases == {False: (5, [3, 2]), True: (4, [2, 2])}
    print("Unique IDs and case counts by cache status", cases)

    deposit = read_json("deposit")
    ledger = deposit["ledger"]
    assert [r["status"] for r in ledger] == ["pending", "confirmed", "confirmed", "retracted", "retracted"]
    assert [r["usd"] for r in ledger] == [0, 25000, 25000, 0, 0]
    assert deposit["decisions"] == {"off": [0.86, "high", 3], "on": [0.91, "critical", 4]}
    print("Simulated deposit decisions", deposit["decisions"])

    tests = read_json("offline")
    assert len(tests) == len({(r["suite"], r["case"]) for r in tests}) == 144
    assert Counter(r["outcome"] for r in tests) == {"passed": 143, "skipped": 1}
    assert Counter(r["suite"] for r in tests if r["outcome"] == "passed") == {
        "Replay producer": 7, "Normalization": 11, "E-10": 29, "Case state": 8,
        "Market rules": 28, "Inflow": 23, "Wallet graph": 7,
        "Query layer": 26, "Replay evaluator": 4,
    }
    assert [r["suite"] for r in tests if r["outcome"] == "skipped"] == ["Wallet graph"]
    print("Offline test summary", Counter(r["outcome"] for r in tests))


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("Run without -O so that all checks are active.")
    main()
