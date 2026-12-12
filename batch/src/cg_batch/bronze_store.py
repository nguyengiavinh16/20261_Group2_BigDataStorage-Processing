"""Unified Bronze storage helper (MinIO/GCS via S3 API + --local-dir offline mode) and data_budget guard."""

from __future__ import annotations

import re
from collections.abc import Iterator
from pathlib import Path

from cryptoguard_common.config import load_config
from cryptoguard_common.log import get_logger

log = get_logger("cg_batch.bronze_store")

_DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
_BINANCE_DATASETS = ("trades", "klines_1m")


def validate_date_str(date_str: str) -> str:
    s = date_str.strip()
    if not _DATE_RE.match(s):
        raise ValueError(f"Invalid date {date_str!r}; expected YYYY-MM-DD")
    return s


def enforce_data_budget(
    cfg: dict,
    *,
    symbols: list[str] | None = None,
    days: int | None = None,
    eth_days: int | None = None,
) -> None:
    """Enforce cfg['data_budget'] caps so local dev never exceeds disk/bandwidth budgets."""
    budget = cfg.get("data_budget") or {}
    if symbols is not None:
        max_sym = int(budget.get("max_symbols", 10))
        if len(symbols) > max_sym:
            raise ValueError(f"data_budget exceeded: {len(symbols)} symbols > max_symbols={max_sym}")
    if days is not None:
        max_days = int(budget.get("max_days_history", 7))
        if days > max_days:
            raise ValueError(f"data_budget exceeded: {days} days > max_days_history={max_days}")
    if eth_days is not None:
        max_eth = int(budget.get("eth_days", 1))
        if eth_days > max_eth:
            raise ValueError(f"data_budget exceeded: {eth_days} eth_days > eth_days={max_eth}")


# ---- Bronze key builders (relative to bucket, prefixed with bronze_prefix) ----
def _prefixed(bronze_prefix: str, rel: str) -> str:
    p = bronze_prefix.strip("/")
    return f"{p}/{rel.lstrip('/')}" if p else rel.lstrip("/")


def bronze_key_binance_vision(
    dataset: str,
    native_symbol: str,
    date_str: str,
    bronze_prefix: str = "bronze",
) -> str:
    if dataset not in _BINANCE_DATASETS:
        raise ValueError(f"Unsupported binance.vision dataset: {dataset!r}")
    d = validate_date_str(date_str)
    sym = native_symbol.strip().upper()
    if not sym:
        raise ValueError("native_symbol cannot be empty")
    return _prefixed(bronze_prefix, f"binance_vision/spot/{dataset}/{sym}/{d}.zip")


def bronze_key_aws_eth(date_str: str, filename: str, bronze_prefix: str = "bronze") -> str:
    d = validate_date_str(date_str)
    name = Path(filename).name
    if not name:
        raise ValueError("filename cannot be empty")
    return _prefixed(bronze_prefix, f"aws_eth/token_transfers/date={d}/{name}")


def bronze_key_ofac(date_str: str, bronze_prefix: str = "bronze") -> str:
    d = validate_date_str(date_str)
    return _prefixed(bronze_prefix, f"ofac/sdn/{d}.xml")


def bronze_key_darklist(date_str: str, bronze_prefix: str = "bronze") -> str:
    d = validate_date_str(date_str)
    return _prefixed(bronze_prefix, f"darklist/{d}.json")


def bronze_key_pump_dataset(filename: str = "pump_telegram.csv", bronze_prefix: str = "bronze") -> str:
    name = Path(filename).name
    if not name:
        raise ValueError("filename cannot be empty")
    return _prefixed(bronze_prefix, f"pump_dataset/{name}")


def bronze_key_gdelt(date_str: str, filename: str, bronze_prefix: str = "bronze") -> str:
    d = validate_date_str(date_str)
    name = Path(filename).name
    if not name:
        raise ValueError("filename cannot be empty")
    return _prefixed(bronze_prefix, f"gdelt/date={d}/{name}")


def bronze_key_kafka(
    topic_name: str,
    date_str: str,
    hour: int | str,
    filename: str,
    bronze_prefix: str = "bronze",
) -> str:
    d = validate_date_str(date_str)
    hh = int(hour)
    if not (0 <= hh <= 23):
        raise ValueError(f"Invalid hour: {hour}")
    return _prefixed(bronze_prefix, f"kafka/{topic_name}/dt={d}/hour={hh:02d}/{Path(filename).name}")


def make_s3_client(cfg: dict | None = None):
    import boto3
    from botocore.config import Config

    c = cfg or load_config()
    st = c["storage"]
    return boto3.client(
        "s3",
        endpoint_url=st["endpoint"],
        aws_access_key_id=st.get("access_key", ""),
        aws_secret_access_key=st.get("secret_key", ""),
        region_name=st.get("region", "us-east-1"),
        config=Config(
            signature_version="s3v4",
            s3={"addressing_style": "path" if st.get("path_style", True) else "virtual"},
            connect_timeout=15,
            read_timeout=60,
            retries={"max_attempts": 3, "mode": "standard"},
        ),
    )


def make_unsigned_s3_client(region: str = "us-east-2"):
    import boto3
    from botocore import UNSIGNED
    from botocore.config import Config

    return boto3.client(
        "s3",
        region_name=region,
        config=Config(
            signature_version=UNSIGNED,
            connect_timeout=15,
            read_timeout=120,
            retries={"max_attempts": 3, "mode": "standard"},
        ),
    )


class BronzeStore:
    """Read/write Bronze objects on S3/MinIO (`cfg['storage']['bucket']`) or `--local-dir`."""

    def __init__(
        self,
        cfg: dict | None = None,
        *,
        local_dir: str | Path | None = None,
        s3_client=None,
    ) -> None:
        self.cfg = cfg or load_config()
        st = self.cfg["storage"]
        self.bucket: str = st["bucket"]
        self.bronze_prefix: str = st.get("bronze_prefix", "bronze")
        self.local_dir = Path(local_dir).resolve() if local_dir else None
        self._client = s3_client

    @property
    def is_local(self) -> bool:
        return self.local_dir is not None

    @property
    def client(self):
        if self._client is None:
            self._client = make_s3_client(self.cfg)
        return self._client

    def _local_path(self, key: str) -> Path:
        assert self.local_dir is not None
        return self.local_dir / Path(key.lstrip("/"))

    def uri_for(self, key: str, scheme: str = "s3a") -> str:
        clean = key.lstrip("/")
        if self.local_dir is not None:
            return str(self._local_path(clean))
        return f"{scheme}://{self.bucket}/{clean}"

    def ensure_bucket(self) -> None:
        from botocore.exceptions import ClientError

        if self.local_dir is not None:
            (self.local_dir / self.bronze_prefix).mkdir(parents=True, exist_ok=True)
            return
        try:
            self.client.head_bucket(Bucket=self.bucket)
        except ClientError:
            log.info(f"creating bucket {self.bucket}")
            self.client.create_bucket(Bucket=self.bucket)

    def exists(self, key: str) -> bool:
        from botocore.exceptions import ClientError

        clean = key.lstrip("/")
        if self.local_dir is not None:
            p = self._local_path(clean)
            return p.is_file() and p.stat().st_size > 0
        try:
            resp = self.client.head_object(Bucket=self.bucket, Key=clean)
            return int(resp.get("ContentLength", 0)) > 0
        except ClientError as exc:
            code = str(exc.response.get("Error", {}).get("Code", ""))
            if code in ("404", "NoSuchKey", "NotFound"):
                return False
            raise

    def put_bytes(self, key: str, data: bytes, content_type: str = "application/octet-stream") -> str:
        clean = key.lstrip("/")
        if self.local_dir is not None:
            target = self._local_path(clean)
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_bytes(data)
            return str(target)
        self.ensure_bucket()
        self.client.put_object(Bucket=self.bucket, Key=clean, Body=data, ContentType=content_type)
        return f"s3://{self.bucket}/{clean}"

    def get_bytes(self, key: str) -> bytes:
        clean = key.lstrip("/")
        if self.local_dir is not None:
            return self._local_path(clean).read_bytes()
        resp = self.client.get_object(Bucket=self.bucket, Key=clean)
        return resp["Body"].read()

    def list_keys(self, prefix: str = "") -> list[str]:
        clean = prefix.lstrip("/")
        if self.local_dir is not None:
            if not self.local_dir.exists():
                return []
            keys: list[str] = []
            for p in sorted(self.local_dir.rglob("*")):
                if p.is_file():
                    rel = p.relative_to(self.local_dir).as_posix()
                    if rel.startswith(clean):
                        keys.append(rel)
            return keys

        keys = []
        paginator = self.client.get_paginator("list_objects_v2")
        for page in paginator.paginate(Bucket=self.bucket, Prefix=clean):
            for item in page.get("Contents", []):
                keys.append(item["Key"])
        return sorted(keys)

    def iter_bytes(self, prefix: str) -> Iterator[tuple[str, bytes]]:
        for k in self.list_keys(prefix):
            yield k, self.get_bytes(k)
