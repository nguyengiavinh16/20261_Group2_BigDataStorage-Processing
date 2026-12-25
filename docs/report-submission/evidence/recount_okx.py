"""Recount the archived sample, without a running exchange or Kafka."""
import collections
import csv
import json
from pathlib import Path

def main():
    path = Path(__file__).with_name("okx.csv")
    by_symbol = collections.defaultdict(list)
    with path.open(newline="", encoding="utf8") as source:
        records = list(csv.DictReader(source))
    for row in records:
        if row["kind"] == "trade":
            by_symbol[row["instrument"]].append((int(row["trade_id"]), int(row["count"])))
    report = {"lines": len({row["line"] for row in records}), "symbols": {}}
    for symbol, rows in sorted(by_symbol.items()):
        pairs = list(zip(rows, rows[1:]))
        gaps = [sum(max(0, now - prev - (count if adjusted else 1))
                    for (prev, _), (now, count) in pairs) for adjusted in (False, True)]
        report['symbols'][symbol] = {
            'messages': len(rows), 'fills': sum(count for _, count in rows),
            'aggregated': sum(count > 1 for _, count in rows),
            'unit_step': gaps[0], 'count_aware': gaps[1],
            'largest_step': max([(a, b, c) for (a, _), (b, c) in pairs],
                                key=lambda step: step[2])
        }
    print(json.dumps(report, indent=2))


if __name__ == '__main__':
    main()
