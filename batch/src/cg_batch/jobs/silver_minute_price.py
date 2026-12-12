"""Bronze klines_1m -> cg.silver.minute_price (BAT-05) for USD as-of joins."""

from __future__ import annotations

import argparse
import csv
import io
import re
import zipfile
from typing import Any

from cg_batch.bronze_store import BronzeStore, validate_date_str
from cg_batch.spark_session import get_spark
from cryptoguard_common.config import load_config
from cryptoguard_common.log import get_logger
from cryptoguard_common.reference import USD_QUOTES, symbol_map
from cryptoguard_common.timeutil import US_PER_SECOND, epoch_to_us, floor_to_window

log = get_logger("cg_batch.jobs.silver_minute_price")

_KLINE_SYM_RE = re.compile(r"/klines_1m/([A-Za-z0-9_-]+)/\d{4}-\d{2}-\d{2}\.zip$")
_WRAPPED_ALIASES = {"ETH": "WETH", "BTC": "WBTC"}


def _extract_kline_symbol(key: str) -> str:
    m = _KLINE_SYM_RE.search(key)
    if m:
        return m.group(1).upper()
    fname = key.rsplit("/", 1)[-1]
    return fname.split("-1m-", 1)[0].upper()


def parse_binance_klines_zip(
    zip_bytes: bytes,
    native_symbol: str,
    *,
    source: str = "binance_vision",
) -> list[dict[str, Any]]:
    """Parse 1m klines zip into rows for cg.silver.minute_price (asset, minute_ts_us, price_usd, source)."""
    info = symbol_map().get(("binance", native_symbol.upper()))
    if info is None or info.quote not in USD_QUOTES:
        return []

    rows: list[dict[str, Any]] = []
    with zipfile.ZipFile(io.BytesIO(zip_bytes), "r") as zf:
        for name in zf.namelist():
            if not name.lower().endswith(".csv"):
                continue
            with zf.open(name, "r") as fp:
                for raw in csv.reader(io.TextIOWrapper(fp, encoding="utf-8")):
                    if not raw or not raw[0].strip() or not raw[0].strip()[0].isdigit():
                        continue
                    if len(raw) < 5:
                        continue
                    minute_ts_us = floor_to_window(epoch_to_us(raw[0]), 60)
                    close_px = float(raw[4])
                    if close_px <= 0:
                        continue
                    rows.append(
                        {
                            "asset": info.base,
                            "minute_ts_us": minute_ts_us,
                            "price_usd": close_px,
                            "source": source,
                        }
                    )
                    wrapped = _WRAPPED_ALIASES.get(info.base)
                    if wrapped:
                        rows.append(
                            {
                                "asset": wrapped,
                                "minute_ts_us": minute_ts_us,
                                "price_usd": close_px,
                                "source": source,
                            }
                        )
    return rows


def run_silver_minute_price(
    date_str: str,
    *,
    local_dir: str | None = None,
    cfg: dict | None = None,
) -> int:
    from pyspark.sql import functions as F  # noqa: N812
    from pyspark.sql.window import Window

    c = cfg or load_config()
    d = validate_date_str(date_str)
    store = BronzeStore(c, local_dir=local_dir)
    spark = get_spark(f"cg-silver-minute-price-{d}", c)

    prefix = f"{store.bronze_prefix}/binance_vision/spot/klines_1m/"
    keys = [k for k in store.list_keys(prefix) if k.endswith(f"/{d}.zip")]
    rows: list[dict[str, Any]] = []
    for k in keys:
        rows.extend(parse_binance_klines_zip(store.get_bytes(k), _extract_kline_symbol(k)))
    if not rows:
        return 0

    df = spark.createDataFrame(rows).withColumn(
        "minute_ts", F.timestamp_micros(F.col("minute_ts_us"))
    )
    win = Window.partitionBy("asset", "minute_ts_us").orderBy(F.col("price_usd").desc())
    dedup_df = df.withColumn("_rn", F.row_number().over(win)).filter(F.col("_rn") == 1).drop("_rn")
    dedup_df.createOrReplaceTempView("_stg_minute_price")
    spark.sql(
        """
        MERGE INTO cg.silver.minute_price AS t
        USING _stg_minute_price AS s
        ON t.asset = s.asset AND t.minute_ts_us = s.minute_ts_us
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
        """
    )
    _ = US_PER_SECOND
    return int(dedup_df.count())


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Bronze klines_1m -> cg.silver.minute_price")
    parser.add_argument("--date", required=True)
    parser.add_argument("--local-dir", default=None)
    args = parser.parse_args(argv)
    run_silver_minute_price(args.date, local_dir=args.local_dir)


if __name__ == "__main__":
    main()
