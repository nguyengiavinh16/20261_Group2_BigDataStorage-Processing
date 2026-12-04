import csv
import re

from cg_batch.graph import risk
from cg_batch.tools import exchange_wallets as tool
from cryptoguard_common.paths import contracts_dir
from cryptoguard_common.reference import symbol_map

JS = """
module.exports = {
  ethereum: {
    ownTokens: ['0x75231f58b43240c9718dd58b4967c5114342a86c'], // OKB
    owners: [
      '0x03AE1a796dfe0400439211133d065bda774b9d3e',
      "0x5041ed759dd4afc3a72b8192c143f72f4724081a", // comment
      '0x03ae1a796dfe0400439211133d065bda774b9d3e',
    ], //ETH DONE
  },
  bsc: { owners: ['0x' + '1' * 40] },
}
"""


def test_ethereum_owners_reads_only_the_owners_literal():
    assert tool.ethereum_owners(JS) == [
        "0x03ae1a796dfe0400439211133d065bda774b9d3e",
        "0x5041ed759dd4afc3a72b8192c143f72f4724081a",
    ]


def test_merge_rows_is_idempotent():
    row = {"exchange": "okx", "address": "0x" + "a" * 40}
    assert tool.merge_rows([row], [row, {"exchange": "okx", "address": "0x" + "b" * 40}]) == [
        row,
        {"exchange": "okx", "address": "0x" + "b" * 40},
    ]


def test_reference_csv_every_row_is_sourced_and_valid():
    with open(
        contracts_dir() / "reference" / "exchange_wallets.csv", newline="", encoding="utf-8"
    ) as f:
        rows = list(csv.DictReader(f))
    assert tuple(rows[0]) == tool.COLUMNS if rows else True
    exchanges = {ex for ex, _ in symbol_map()}
    seen = set()
    for r in rows:
        assert r["chain"] == "eth" and re.fullmatch(r"0x[0-9a-f]{40}", r["address"])
        assert r["source_url"].startswith("https://") and r["exchange"] in exchanges
        assert (r["exchange"], r["address"]) not in seen
        seen.add((r["exchange"], r["address"]))
    assert len(risk.exchange_wallets()) == len({r["address"] for r in rows})
