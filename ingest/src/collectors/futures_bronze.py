"""Bronze downloader for P4 order-book depth & futures derivatives datasets (owner: R2).

Supports three public daily datasets without requiring API keys:
- ``bookDepth``: Binance UM futures daily book depth (~30s snapshots, ±1%..±5%).
  # VERIFY: https://data.binance.vision/data/futures/um/daily/bookDepth/<SYMBOL>/<SYMBOL>-bookDepth-YYYY-MM-DD.zip
- ``metrics``: Binance UM futures daily derivatives metrics (5m open interest, long/short ratios).
  # VERIFY: https://data.binance.vision/data/futures/um/daily/metrics/<SYMBOL>/<SYMBOL>-metrics-YYYY-MM-DD.zip
- ``tardis_book25``: Tardis.dev free 1st-of-month 25-level book snapshot samples.
  # VERIFY: https://datasets.tardis.dev/v1/<exchange>/book_snapshot_25/YYYY/MM/DD/<SYMBOL>.csv.gz
  # Confirm exchange slug and free sample availability at https://docs.tardis.dev/downloadable-csv-files
"""

from __future__ import annotations

import argparse
import hashlib
import json
import urllib.request
from collections.abc import Callable, Sequence
from datetime import date
from pathlib import Path
from typing import Any

from cryptoguard_common.config import load_config
from cryptoguard_common.log import get_logger

BINANCE_FUTURES_BASE = "https://data.binance.vision/data/futures/um/daily"
TARDIS_BASE = "https://datasets.tardis.dev/v1"
VALID_DATASETS = ("bookDepth", "metrics", "tardis_book25")


def _normalize_date_str(date_str: str) -> str:
    parsed = date.fromisoformat(date_str.strip())
    return parsed.isoformat()


def book_depth_url(native_symbol: str, date_str: str) -> str:
    """Return Binance UM futures daily bookDepth zip URL."""
    sym = native_symbol.strip().upper()
    day = _normalize_date_str(date_str)
    return f"{BINANCE_FUTURES_BASE}/bookDepth/{sym}/{sym}-bookDepth-{day}.zip"


def futures_metrics_url(native_symbol: str, date_str: str) -> str:
    """Return Binance UM futures daily metrics zip URL."""
    sym = native_symbol.strip().upper()
    day = _normalize_date_str(date_str)
    return f"{BINANCE_FUTURES_BASE}/metrics/{sym}/{sym}-metrics-{day}.zip"


def tardis_book25_url(exchange: str, native_symbol: str, date_str: str) -> str:
    """Return Tardis.dev daily book_snapshot_25 csv.gz URL (free samples on 1st of month)."""
    ex = exchange.strip().lower()
    sym = native_symbol.strip().upper()
    day = date.fromisoformat(_normalize_date_str(date_str))
    return f"{TARDIS_BASE}/{ex}/book_snapshot_25/{day.year:04d}/{day.month:02d}/{day.day:02d}/{sym}.csv.gz"


def dataset_url(
    dataset: str,
    native_symbol: str,
    date_str: str,
    *,
    exchange: str = "binance-futures",
) -> str:
    if dataset == "bookDepth":
        return book_depth_url(native_symbol, date_str)
    if dataset == "metrics":
        return futures_metrics_url(native_symbol, date_str)
    if dataset == "tardis_book25":
        return tardis_book25_url(exchange, native_symbol, date_str)
    raise ValueError(f"Unknown dataset {dataset!r}; expected one of {VALID_DATASETS}")


def bronze_futures_key(
    bronze_prefix: str,
    dataset: str,
    native_symbol: str,
    date_str: str,
    *,
    exchange: str = "binance-futures",
) -> str:
    """Build Bronze object key for historical depth/derivatives files."""
    prefix = bronze_prefix.strip("/")
    sym = native_symbol.strip().upper()
    day = _normalize_date_str(date_str)
    if dataset == "bookDepth":
        return f"{prefix}/binance_vision/futures_um/bookDepth/{sym}/{day}.zip"
    if dataset == "metrics":
        return f"{prefix}/binance_vision/futures_um/metrics/{sym}/{day}.zip"
    if dataset == "tardis_book25":
        ex = exchange.strip().lower()
        return f"{prefix}/tardis/book_snapshot_25/{ex}/{sym}/{day}.csv.gz"
    raise ValueError(f"Unknown dataset {dataset!r}; expected one of {VALID_DATASETS}")


def parse_sha256_checksum(text: str) -> str:
    """Parse ``<64-char sha256 hex>  <filename>`` into lowercase hex digest."""
    parts = text.strip().split()
    if not parts:
        raise ValueError(f"Empty checksum content: {text!r}")
    digest = parts[0].lower()
    if len(digest) != 64 or any(ch not in "0123456789abcdef" for ch in digest):
        raise ValueError(f"Invalid SHA-256 checksum line: {text[:80]!r}")
    return digest


def verify_sha256(payload: bytes, expected_hex: str) -> bool:
    """Return True when SHA-256 of ``payload`` matches ``expected_hex``."""
    return hashlib.sha256(payload).hexdigest() == expected_hex.strip().lower()


def enforce_data_budget(symbols: Sequence[str], dates: Sequence[str], cfg: dict) -> None:
    """Enforce ``cfg['data_budget']`` caps for symbols and history days."""
    budget = cfg.get("data_budget") or {}
    max_symbols = int(budget.get("max_symbols", 10))
    max_days = int(budget.get("max_days_history", 7))
    unique_syms = {s.strip().upper() for s in symbols if s.strip()}
    unique_dates = {_normalize_date_str(d) for d in dates if d.strip()}
    if len(unique_syms) > max_symbols:
        raise ValueError(
            f"Requested {len(unique_syms)} symbols exceeds data_budget.max_symbols={max_symbols}"
        )
    if len(unique_dates) > max_days:
        raise ValueError(
            f"Requested {len(unique_dates)} dates exceeds data_budget.max_days_history={max_days}"
        )


def _default_fetch(url: str) -> bytes:
    req = urllib.request.Request(url, headers={"User-Agent": "cryptoguard-r2-ingest/1.0"})
    with urllib.request.urlopen(req, timeout=60) as resp:
        return resp.read()


def make_s3_client(cfg: dict) -> Any:
    """Create S3 client lazily so ``--local-dir`` never requires boto3/botocore."""
    import boto3
    from botocore.config import Config

    st = cfg["storage"]
    kwargs: dict[str, Any] = {
        "endpoint_url": st["endpoint"],
        "region_name": st.get("region", "us-east-1"),
    }
    if st.get("access_key"):
        kwargs["aws_access_key_id"] = st["access_key"]
    if st.get("secret_key"):
        kwargs["aws_secret_access_key"] = st["secret_key"]
    if st.get("path_style", True):
        kwargs["config"] = Config(s3={"addressing_style": "path"})
    return boto3.client("s3", **kwargs)


def _s3_exists(s3_client: Any, bucket: str, key: str) -> bool:
    try:
        s3_client.head_object(Bucket=bucket, Key=key)
        return True
    except Exception:  # noqa: BLE001 - treat missing/404 as absent
        return False


def download_dataset_to_bronze(
    dataset: str,
    symbols: Sequence[str],
    dates: Sequence[str],
    *,
    cfg: dict | None = None,
    exchange: str = "binance-futures",
    local_dir: str | Path | None = None,
    s3_client: Any | None = None,
    fetch_fn: Callable[[str], bytes] | None = None,
    verify_checksum: bool = True,
    overwrite: bool = False,
    override_budget: bool = False,
) -> list[dict]:
    """Download daily depth/derivatives files into Bronze (idempotent unless ``overwrite=True``)."""
    if dataset not in VALID_DATASETS:
        raise ValueError(f"Unknown dataset {dataset!r}; expected one of {VALID_DATASETS}")
    cfg = cfg or load_config()
    if not override_budget:
        enforce_data_budget(symbols, dates, cfg)

    log = get_logger("collectors.futures_bronze")
    fetcher = fetch_fn or _default_fetch
    bronze_prefix = cfg["storage"].get("bronze_prefix", "bronze")
    bucket = cfg["storage"]["bucket"]
    local_base = Path(local_dir) if local_dir is not None else None
    client = None if local_base is not None else (s3_client or make_s3_client(cfg))

    results: list[dict] = []
    for raw_sym in symbols:
        sym = raw_sym.strip().upper()
        for raw_date in dates:
            day = _normalize_date_str(raw_date)
            url = dataset_url(dataset, sym, day, exchange=exchange)
            key = bronze_futures_key(bronze_prefix, dataset, sym, day, exchange=exchange)

            if local_base is not None:
                dest = local_base / key
                if dest.exists() and not overwrite:
                    results.append(
                        {
                            "dataset": dataset,
                            "symbol": sym,
                            "date": day,
                            "key": key,
                            "status": "skipped",
                            "bytes": dest.stat().st_size,
                            "target": str(dest),
                        }
                    )
                    continue
            else:
                assert client is not None
                if not overwrite and _s3_exists(client, bucket, key):
                    results.append(
                        {
                            "dataset": dataset,
                            "symbol": sym,
                            "date": day,
                            "key": key,
                            "status": "skipped",
                            "bytes": 0,
                            "target": f"s3://{bucket}/{key}",
                        }
                    )
                    continue

            payload = fetcher(url)
            checksum_verified: bool | None = None
            if dataset in ("bookDepth", "metrics") and verify_checksum:
                expected = parse_sha256_checksum(fetcher(f"{url}.CHECKSUM").decode("utf-8"))
                if not verify_sha256(payload, expected):
                    raise ValueError(f"SHA-256 mismatch for {url} (expected {expected})")
                checksum_verified = True

            if local_base is not None:
                dest = local_base / key
                dest.parent.mkdir(parents=True, exist_ok=True)
                dest.write_bytes(payload)
                target = str(dest)
            else:
                assert client is not None
                content_type = "application/gzip" if key.endswith(".gz") else "application/zip"
                client.put_object(Bucket=bucket, Key=key, Body=payload, ContentType=content_type)
                target = f"s3://{bucket}/{key}"

            log.info(
                f"downloaded dataset={dataset} symbol={sym} date={day} bytes={len(payload)} -> {target}"
            )
            results.append(
                {
                    "dataset": dataset,
                    "symbol": sym,
                    "date": day,
                    "url": url,
                    "key": key,
                    "status": "downloaded",
                    "bytes": len(payload),
                    "checksum_verified": checksum_verified,
                    "target": target,
                }
            )
    return results


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        description="Download Binance futures bookDepth/metrics or Tardis book_snapshot_25 to Bronze"
    )
    parser.add_argument("--dataset", choices=VALID_DATASETS, required=True)
    parser.add_argument("--symbol", action="append", required=True)
    parser.add_argument("--date", action="append", required=True)
    parser.add_argument("--exchange", type=str, default="binance-futures")
    parser.add_argument("--local-dir", type=str, default=None)
    parser.add_argument("--no-verify-checksum", action="store_true")
    parser.add_argument("--overwrite", action="store_true")
    parser.add_argument("--override-budget", action="store_true")
    args = parser.parse_args(argv)

    summary = download_dataset_to_bronze(
        args.dataset,
        args.symbol,
        args.date,
        exchange=args.exchange,
        local_dir=args.local_dir,
        verify_checksum=not args.no_verify_checksum,
        overwrite=args.overwrite,
        override_budget=args.override_budget,
    )
    print(json.dumps(summary, indent=2))


if __name__ == "__main__":
    main()
