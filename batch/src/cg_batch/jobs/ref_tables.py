"""Populate Iceberg reference helpers from contracts/reference/ CSVs."""

from __future__ import annotations

import argparse
import csv
from pathlib import Path
from typing import Any

from cg_batch.spark_session import get_spark
from cryptoguard_common.config import load_config
from cryptoguard_common.paths import contracts_dir
from cryptoguard_common.reference import symbol_map


def _read_csv(path: Path) -> list[dict[str, str]]:
    lines = [
        ln
        for ln in path.read_text(encoding="utf-8").splitlines()
        if ln.strip() and not ln.lstrip().startswith("#")
    ]
    return list(csv.DictReader(lines))


def build_symbol_map_rows() -> list[dict[str, Any]]:
    return [
        {
            "exchange": info.exchange,
            "native_symbol": info.native_symbol,
            "symbol": info.symbol,
            "base": info.base,
            "quote": info.quote,
        }
        for info in sorted(symbol_map().values(), key=lambda x: (x.exchange, x.symbol, x.native_symbol))
    ]


def build_token_registry_rows(csv_path: Path | None = None) -> list[dict[str, Any]]:
    p = csv_path or (contracts_dir() / "reference" / "token_registry.csv")
    return [
        {
            "token_address": r["token_address"].strip().lower(),
            "symbol": r["symbol"].strip().upper(),
            "decimals": int(r["decimals"]),
            "is_stable": r.get("is_usd_pegged", r.get("is_stable", "false")).strip().lower() in ("true", "1"),
        }
        for r in _read_csv(p)
    ]


def build_exchange_wallet_rows(csv_path: Path | None = None) -> list[dict[str, Any]]:
    p = csv_path or (contracts_dir() / "reference" / "exchange_wallets.csv")
    return [
        {
            "address": r["address"].strip().lower(),
            "exchange": r["exchange"].strip().lower(),
            "label": r.get("label", "").strip(),
            "source": r.get("source", "").strip(),
        }
        for r in _read_csv(p)
    ]


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.parse_args()
    cfg = load_config()
    spark = get_spark("cg-ref-tables", cfg)
    spark.sql("CREATE NAMESPACE IF NOT EXISTS cg.ref")
    spark.createDataFrame(build_symbol_map_rows()).writeTo("cg.ref.symbol_map").createOrReplace()
    spark.createDataFrame(build_token_registry_rows()).writeTo("cg.ref.token_registry").createOrReplace()
    spark.createDataFrame(build_exchange_wallet_rows()).writeTo("cg.ref.exchange_wallets").createOrReplace()


if __name__ == "__main__":
    main()
