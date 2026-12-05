"""Bronze Binance klines_1m -> cg.silver.minute_price for USD conversion."""

from __future__ import annotations

import argparse
import csv
import io
import re
import zipfile
from datetime import datetime, timezone
from typing import Any

from cg_batch.s3 import validate_date_str
from cg_batch.spark_session import bronze_uri, get_spark
from cryptoguard_common.config import load_config
from cryptoguard_common.reference import USD_QUOTES, symbol_map
from cryptoguard_common.timeutil import epoch_to_us, floor_to_window

_SYM_RE = re.compile(r"symbol=([A-Za-z0-9_-]+)/")


def parse_binance_klines_zip(zip_bytes: bytes, native_symbol: str) -> list[dict[str, Any]]:
    info = symbol_map().get(("binance", native_symbol.upper()))
    if info is None or info.quote not in USD_QUOTES:
        return []
    rows: list[dict[str, Any]] = []
    with zipfile.ZipFile(io.BytesIO(zip_bytes)) as zf:
        for name in zf.namelist():
            if not name.lower().endswith(".csv"):
                continue
            with zf.open(name) as fh:
                for raw in csv.reader(io.TextIOWrapper(fh, encoding="utf-8")):
                    if not raw or len(raw) < 5 or raw[0].strip().lower().startswith("open"):
                        continue
                    minute_us = floor_to_window(epoch_to_us(raw[0]), 60)
                    close_px = float(raw[4])
                    if close_px <= 0:
                        continue
                    rows.append(
                        {
                            "asset": info.base,
                            "minute_ts_us": minute_us,
                            "minute_ts": datetime.fromtimestamp(minute_us / 1_000_000.0, tz=timezone.utc),
                            "price_usd": close_px,
                            "source": "binance_vision",
                        }
                    )
    return rows


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--date", required=True)
    args = parser.parse_args()
    d = validate_date_str(args.date)
    cfg = load_config()
    spark = get_spark(f"cg-silver-minute-price-{d}", cfg)
    glob = bronze_uri(cfg, "binance_vision", "klines_1m", "symbol=*", f"date={d}", "*.zip")
    bin_df = spark.read.format("binaryFile").load(glob)
    rows: list[dict[str, Any]] = []
    for item in bin_df.select("path", "content").collect():
        m = _SYM_RE.search(str(item.path))
        sym = m.group(1).upper() if m else str(item.path).rsplit("/", 1)[-1].split("-1m-", 1)[0].upper()
        rows.extend(parse_binance_klines_zip(bytes(item.content), sym))
    if rows:
        spark.createDataFrame(rows).writeTo("cg.silver.minute_price").overwritePartitions()


if __name__ == "__main__":
    main()
