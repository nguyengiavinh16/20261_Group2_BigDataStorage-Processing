"""AWS Public Blockchain Ethereum ERC-20 token_transfers Parquet ingester."""

from __future__ import annotations

import argparse
from typing import Any

from cg_batch.s3 import BronzeStore, bronze_key_aws_eth, make_unsigned_s3_client, validate_date_str
from cryptoguard_common.log import get_logger

log = get_logger("cg_batch.ingest.aws_eth")
AWS_PUBLIC_BLOCKCHAIN_BUCKET = "aws-public-blockchain"
AWS_PUBLIC_BLOCKCHAIN_REGION = "us-east-2"
AWS_ETH_TOKEN_TRANSFERS_PREFIX = "v1.0/eth/token_transfers"


def ingest_aws_eth_day(
    date_str: str,
    *,
    local_dir: str | None = None,
    max_files: int | None = None,
    force: bool = False,
) -> dict[str, Any]:
    d = validate_date_str(date_str)
    public_s3 = make_unsigned_s3_client(region=AWS_PUBLIC_BLOCKCHAIN_REGION)
    store = BronzeStore(local_dir=local_dir)
    prefix = f"{AWS_ETH_TOKEN_TRANSFERS_PREFIX}/date={d}/"
    keys: list[str] = []
    for page in public_s3.get_paginator("list_objects_v2").paginate(
        Bucket=AWS_PUBLIC_BLOCKCHAIN_BUCKET, Prefix=prefix
    ):
        for obj in page.get("Contents", []):
            if obj["Key"].lower().endswith(".parquet") and int(obj.get("Size", 0)) > 0:
                keys.append(obj["Key"])
    keys.sort()
    if max_files is not None:
        keys = keys[:max_files]
    saved = 0
    for rkey in keys:
        bkey = bronze_key_aws_eth(d, rkey.rsplit("/", 1)[-1])
        if not force and store.exists(bkey):
            continue
        body = public_s3.get_object(Bucket=AWS_PUBLIC_BLOCKCHAIN_BUCKET, Key=rkey)["Body"].read()
        store.put_bytes(bkey, body, content_type="application/octet-stream")
        saved += 1
    return {"date": d, "files_found": len(keys), "saved": saved}


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--date", required=True)
    parser.add_argument("--max-files", type=int, default=1)
    parser.add_argument("--local-dir", default=None)
    parser.add_argument("--force", action="store_true")
    args = parser.parse_args()
    log.info(
        "aws_eth ingest: %s",
        ingest_aws_eth_day(args.date, local_dir=args.local_dir, max_files=args.max_files, force=args.force),
    )


if __name__ == "__main__":
    main()
