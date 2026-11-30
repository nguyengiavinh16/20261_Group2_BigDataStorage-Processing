"""Build contracts/reference/exchange_wallets.csv rows from a DefiLlama-Adapters CEX file (BAT-13).

    PYTHONPATH=batch/src python -m cg_batch.tools.exchange_wallets --file <local copy of projects/okex/index.js> \
        --exchange okx --source-url https://github.com/DefiLlama/DefiLlama-Adapters/blob/<sha>/projects/okex/index.js

Addresses are copied from the `ethereum: { ... owners: [ ... ] }` literal of the file, never typed by hand
(R4 rule: every row cites a public source_url; addresses are never guessed). Pin source_url to a commit sha
so the cited list cannot change under us. Existing rows are kept; an (exchange, address) already present is
not added twice.
"""

import argparse
import csv
import re
from datetime import date
from pathlib import Path

from cryptoguard_common.paths import contracts_dir

COLUMNS = (
    "chain",
    "address",
    "exchange",
    "wallet_role",
    "source",
    "source_url",
    "added_by",
    "added_on",
)
_ADDR = re.compile(r"['\"](0x[0-9a-fA-F]{40})['\"]")


def ethereum_owners(js: str) -> list[str]:
    """Lowercase, de-duplicated addresses of the first `ethereum: {` section's `owners: [...]` array."""
    start = js.index("ethereum: {")
    open_ = js.index("owners: [", start)
    close = js.index("]", open_)
    seen, out = set(), []
    for a in _ADDR.findall(js[open_:close]):
        a = a.lower()
        if a not in seen:
            seen.add(a)
            out.append(a)
    return out


def merge_rows(existing: list[dict], new: list[dict]) -> list[dict]:
    keys = {(r["exchange"], r["address"].lower()) for r in existing}
    return existing + [r for r in new if (r["exchange"], r["address"]) not in keys]


def main(argv: list[str] | None = None) -> None:
    p = argparse.ArgumentParser(description="DefiLlama CEX adapter → exchange_wallets.csv")
    p.add_argument("--file", required=True, type=Path)
    p.add_argument("--exchange", required=True, help="exchange name as in symbol_map.csv")
    p.add_argument("--source-url", required=True)
    p.add_argument("--role", default="reserve", help="wallet_role (PoR lists = reserve)")
    p.add_argument("--source", default="defillama_adapters")
    p.add_argument("--added-by", default="R4")
    p.add_argument("--out", type=Path, default=None)
    args = p.parse_args(argv)

    out = args.out or contracts_dir() / "reference" / "exchange_wallets.csv"
    with open(out, newline="", encoding="utf-8") as f:
        existing = list(csv.DictReader(f))
    today = date.today().isoformat()
    values = ("eth", args.exchange, args.role, args.source, args.source_url, args.added_by, today)
    new = [
        dict(zip(COLUMNS, (values[0], a, *values[1:]), strict=True))
        for a in ethereum_owners(args.file.read_text(encoding="utf-8"))
    ]
    rows = merge_rows(existing, new)
    with open(out, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=COLUMNS, lineterminator="\n")
        w.writeheader()
        w.writerows(rows)
    print(f"{len(rows) - len(existing)} rows added, {len(rows)} total -> {out}")


if __name__ == "__main__":
    main()
