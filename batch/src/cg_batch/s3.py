"""Bronze S3/MinIO + local filesystem helper and canonical Bronze path builders."""

from __future__ import annotations

import os
import re
from collections.abc import Iterator
from pathlib import Path
from typing import Any

from cryptoguard_common.config import load_config
from cryptoguard_common.log import get_logger

log = get_logger("cg_batch.s3")
_DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
_BINANCE_DATASETS = ("trades", "klines_1m")


def validate_date_str(date_str: str) -> str:
    s = date_str.strip()
    if not _DATE_RE.match(s):
        raise ValueError(f"Invalid date '{date_str}', expected YYYY-MM-DD")
    return s


def bronze_key_binance_vision(
    dataset: str, native_symbol: str, date_str: str, filename: str | None = None
) -> str:
    if dataset not in _BINANCE_DATASETS:
        raise ValueError(f"Unsupported Binance dataset: {dataset}")
    d = validate_date_str(date_str)
    sym = native_symbol.strip().upper()
    if filename is None:
        middle = "trades" if dataset == "trades" else "1m"
        filename = f"{sym}-{middle}-{d}.zip"
    return f"binance_vision/{dataset}/symbol={sym}/date={d}/{filename}"


def bronze_key_aws_eth(date_str: str, filename: str) -> str:
    d = validate_date_str(date_str)
    return f"aws_eth/token_transfers/date={d}/{Path(filename).name}"


def bronze_key_ofac(date_str: str, filename: str = "sdn_advanced.xml") -> str:
    return f"ofac/date={validate_date_str(date_str)}/{filename}"


def bronze_key_darklist(date_str: str, filename: str = "darklist.json") -> str:
    return f"darklist/date={validate_date_str(date_str)}/{filename}"


def bronze_key_pump_dataset(filename: str = "pump_telegram.csv") -> str:
    return f"pump_dataset/{Path(filename).name}"


def bronze_key_gdelt(date_str: str, filename: str) -> str:
    return f"gdelt/date={validate_date_str(date_str)}/{Path(filename).name}"


def make_s3_client(cfg: dict[str, Any] | None = None) -> Any:
    import boto3

    cfg = cfg or load_config()
    scfg = cfg.get("storage", {})
    return boto3.client(
        "s3",
        endpoint_url=scfg.get("endpoint", "http://localhost:30900"),
        aws_access_key_id=os.environ.get("AWS_ACCESS_KEY_ID")
        or os.environ.get("S3_ACCESS_KEY", "minioadmin"),
        aws_secret_access_key=os.environ.get("AWS_SECRET_ACCESS_KEY")
        or os.environ.get("S3_SECRET_KEY", "minioadmin"),
        region_name=scfg.get("region", "us-east-1"),
    )


def make_unsigned_s3_client(region: str = "us-east-2") -> Any:
    import boto3
    from botocore import UNSIGNED
    from botocore.config import Config

    return boto3.client("s3", region_name=region, config=Config(signature_version=UNSIGNED))


class BronzeStore:
    """Read/write Bronze files either on S3/MinIO or a local directory (--local-dir)."""

    def __init__(
        self,
        local_dir: str | Path | None = None,
        *,
        cfg: dict[str, Any] | None = None,
        s3_client: Any | None = None,
    ) -> None:
        self.cfg = cfg or load_config()
        scfg = self.cfg.get("storage", {})
        self.bucket = scfg.get("bucket", "cg-lake")
        self.bronze_prefix = scfg.get("bronze_prefix", "bronze").strip("/")
        self.local_root = Path(local_dir) if local_dir is not None else None
        self._s3 = s3_client

    def _full_key(self, key: str) -> str:
        clean = key.lstrip("/")
        return f"{self.bronze_prefix}/{clean}" if self.bronze_prefix else clean

    def _client(self) -> Any:
        if self._s3 is None:
            self._s3 = make_s3_client(self.cfg)
        return self._s3

    def exists(self, key: str) -> bool:
        full = self._full_key(key)
        if self.local_root is not None:
            return (self.local_root / full).exists()
        from botocore.exceptions import ClientError

        try:
            self._client().head_object(Bucket=self.bucket, Key=full)
            return True
        except ClientError:
            return False

    def put_bytes(self, key: str, data: bytes, content_type: str = "application/octet-stream") -> str:
        full = self._full_key(key)
        if self.local_root is not None:
            dest = self.local_root / full
            dest.parent.mkdir(parents=True, exist_ok=True)
            dest.write_bytes(data)
            return str(dest)
        self._client().put_object(Bucket=self.bucket, Key=full, Body=data, ContentType=content_type)
        return f"s3://{self.bucket}/{full}"

    def get_bytes(self, key: str) -> bytes:
        full = self._full_key(key)
        if self.local_root is not None:
            return (self.local_root / full).read_bytes()
        resp = self._client().get_object(Bucket=self.bucket, Key=full)
        return resp["Body"].read()

    def list_keys(self, prefix: str) -> Iterator[str]:
        full_prefix = self._full_key(prefix)
        if self.local_root is not None:
            base = self.local_root / self.bronze_prefix if self.bronze_prefix else self.local_root
            target = self.local_root / full_prefix
            if not target.exists():
                return
            for p in sorted(target.rglob("*")):
                if p.is_file():
                    yield p.relative_to(base).as_posix()
            return
        paginator = self._client().get_paginator("list_objects_v2")
        strip_pref = f"{self.bronze_prefix}/" if self.bronze_prefix else ""
        for page in paginator.paginate(Bucket=self.bucket, Prefix=full_prefix):
            for obj in page.get("Contents", []):
                k = obj["Key"]
                yield k[len(strip_pref) :] if strip_pref and k.startswith(strip_pref) else k
