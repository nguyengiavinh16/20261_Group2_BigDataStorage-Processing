"""Batch ingest of Ethereum ERC-20 token_transfers Parquet from AWS Public Blockchain (BAT-07)."""

from __future__ import annotations

import argparse
from typing import Any

from cg_batch.bronze_store import (
    BronzeStore,
    bronze_key_aws_eth,
    make_unsigned_s3_client,
    validate_date_str,
)
from cryptoguard_common.config import load_config
from cryptoguard_common.log import get_logger

log = get_logger("cg_batch.ingest.aws_eth")

AWS_PUBLIC_BLOCKCHAIN_BUCKET = "aws-public-blockchain"
AWS_PUBLIC_BLOCKCHAIN_REGION = "us-east-2"
AWS_ETH_TOKEN_TRANSFERS_PREFIX = "v1.0/eth/token_transfers"


class AwsBlockchainIngestError(RuntimeError):
    """Raised on AWS public blockchain S3 access error."""


def build_aws_eth_prefix(date_str: str, base_prefix: str = AWS_ETH_TOKEN_TRANSFERS_PREFIX) -> str:
    d = validate_date_str(date_str)
    return f"{base_prefix.strip('/')}/date={d}/"


def list_remote_parquet_keys(
    s3_client,
    date_str: str,
    bucket: str = AWS_PUBLIC_BLOCKCHAIN_BUCKET,
) -> list[str]:
    from botocore.exceptions import BotoCoreError, ClientError

    prefix = build_aws_eth_prefix(date_str)
    keys: list[str] = []
    try:
        paginator = s3_client.get_paginator("list_objects_v2")
        for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
            for obj in page.get("Contents", []):
                key = obj["Key"]
                if key.lower().endswith(".parquet") and int(obj.get("Size", 0)) > 0:
                    keys.append(key)
    except (BotoCoreError, ClientError) as exc:
        raise AwsBlockchainIngestError(f"Failed listing s3://{bucket}/{prefix}: {exc}") from exc
    return sorted(keys)


def ingest_aws_eth_day(
    date_str: str,
    *,
    local_dir: str | None = None,
    max_files: int | None = None,
    force: bool = False,
    allow_empty: bool = False,
    public_s3_client=None,
    store: BronzeStore | None = None,
    cfg: dict | None = None,
) -> dict[str, Any]:
    c = cfg or load_config()
    d = validate_date_str(date_str)
    src = public_s3_client or make_unsigned_s3_client(region=AWS_PUBLIC_BLOCKCHAIN_REGION)
    bronze = store or BronzeStore(c, local_dir=local_dir)

    remote_keys = list_remote_parquet_keys(src, d)
    if not remote_keys and not allow_empty:
        raise AwsBlockchainIngestError(f"No Parquet files found for {d}")
    if max_files is not None:
        remote_keys = remote_keys[:max_files]

    downloaded: list[str] = []
    skipped: list[str] = []
    for rkey in remote_keys:
        fname = rkey.rsplit("/", 1)[-1]
        dest_key = bronze_key_aws_eth(d, fname, bronze_prefix=bronze.bronze_prefix)
        if not force and bronze.exists(dest_key):
            skipped.append(dest_key)
            continue
        resp = src.get_object(Bucket=AWS_PUBLIC_BLOCKCHAIN_BUCKET, Key=rkey)
        bronze.put_bytes(dest_key, resp["Body"].read(), content_type="application/octet-stream")
        downloaded.append(dest_key)

    return {"date": d, "downloaded": downloaded, "skipped": skipped}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Ingest AWS ETH token_transfers Parquet to Bronze")
    parser.add_argument("--date", required=True)
    parser.add_argument("--max-files", type=int, default=None)
    parser.add_argument("--local-dir", default=None)
    parser.add_argument("--force", action="store_true")
    parser.add_argument("--allow-empty", action="store_true")
    args = parser.parse_args(argv)

    summary = ingest_aws_eth_day(
        args.date,
        local_dir=args.local_dir,
        max_files=args.max_files,
        force=args.force,
        allow_empty=args.allow_empty,
    )
    log.info(
        f"aws_eth date={summary['date']} downloaded={len(summary['downloaded'])} "
        f"skipped={len(summary['skipped'])}"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
