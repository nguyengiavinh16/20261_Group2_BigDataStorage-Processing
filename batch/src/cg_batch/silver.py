"""Bronze → Silver record transforms (BAT-04). Pure Python, run inside Spark mapInPandas by
jobs/bronze_to_silver_trades.

silver.trades = CanonicalTrade v1 + `source` ('binance_vision' | 'live'). quote_qty_usd: the quote notional
itself for USD quotes (trade_row_to_canonical), otherwise quote_qty × the quote asset's USD price of the same
minute from silver.minute_price (brief §4.1 step 6: "quy đổi USD bằng as-of join với minute_price"). No price
for that minute → stays null and is counted (`usd_missing`); the live stream (R3) does not convert yet.

silver.minute_price = close of the 1m klines of <ASSET>USDT (USDT counted as 1.0 USD, like the contract).

Generators yield one record per input line, all with the same keys (OUT_FIELDS / PRICE_OUT_FIELDS):
`reject_reason` is None for valid rows, else PARSE_ERROR | SCHEMA_ERROR | UNKNOWN_SYMBOL | NOT_USD_QUOTED, so
one Spark pass gives both the rows and the data quality counts, without holding a whole file in memory.
"""

import csv
import io
import json
import zipfile
from collections.abc import Iterator, Mapping

from cg_batch.sources.binance_files import KLINE_COLUMNS
from cryptoguard_common.binance_vision import trade_row_to_canonical
from cryptoguard_common.contracts import is_valid
from cryptoguard_common.reference import USD_QUOTES, symbol_map
from cryptoguard_common.timeutil import epoch_to_us, floor_to_window

TRADE_FIELDS = (
    "event_id",
    "exchange",
    "symbol",
    "base",
    "quote",
    "native_symbol",
    "trade_id",
    "price",
    "qty",
    "quote_qty",
    "quote_qty_usd",
    "taker_side",
    "event_ts_us",
    "ingest_ts_us",
    "source",
)
PRICE_FIELDS = ("asset", "minute_ts_us", "price_usd", "source")
REJECT_FIELDS = ("reject_reason", "reject_raw")
OUT_FIELDS = TRADE_FIELDS + REJECT_FIELDS
PRICE_OUT_FIELDS = PRICE_FIELDS + ("native_symbol",) + REJECT_FIELDS
KLINES_SOURCE = "binance_vision_klines_1m"
MINUTE = 60
RAW_MAX = 200

DATASET_URI = "cg://silver/trades"  # Airflow Dataset: binance_vision_daily updates it, data_quality_daily reacts
Prices = Mapping[tuple[str, int], float]  # (asset, minute_ts_us) → USD price


def parse_bronze_key(key: str) -> tuple[str, str, str]:
    """'…/binance_vision/spot/<dataset>/<SYMBOL>/<YYYY-MM-DD>.zip' → (dataset, native_symbol, day)."""
    parts = key.replace("\\", "/").split("/")
    if len(parts) < 3 or not parts[-1].endswith(".zip"):
        raise ValueError(f"not a binance.vision Bronze key: {key}")
    return parts[-3], parts[-2], parts[-1][: -len(".zip")]


def csv_rows(content: bytes) -> Iterator[list[str]]:
    """Rows of the single CSV inside a binance.vision zip (no header; a header line would be skipped)."""
    with zipfile.ZipFile(io.BytesIO(content)) as zf, zf.open(zf.namelist()[0]) as raw:
        for row in csv.reader(io.TextIOWrapper(raw, encoding="utf-8")):
            if row and row[0].strip().lstrip("-").isdigit():
                yield row


def usd_notional(trade: Mapping, prices: Prices) -> float | None:
    if trade.get("quote_qty_usd") is not None:
        return trade["quote_qty_usd"]
    if trade["quote"] in USD_QUOTES:
        return trade["quote_qty"]
    price = prices.get((trade["quote"], floor_to_window(trade["event_ts_us"], MINUTE)))
    return None if price is None else trade["quote_qty"] * price


def _reject(fields: tuple[str, ...], reason: str, raw: str = "", **known) -> dict:
    rec = dict.fromkeys(fields)
    return rec | known | {"reject_reason": reason, "reject_raw": raw[:RAW_MAX]}


def trade_records(
    content: bytes, native_symbol: str, *, ingest_ts_us: int, prices: Prices | None = None
) -> Iterator[dict]:
    """One OUT_FIELDS record per CSV row of a Bronze trades zip (Binance)."""
    known = ("binance", native_symbol) in symbol_map()
    ids = {"native_symbol": native_symbol, "source": "binance_vision"}
    for raw in csv_rows(content):
        if not known:
            yield _reject(OUT_FIELDS, "UNKNOWN_SYMBOL", **ids)
            continue
        try:
            rec = trade_row_to_canonical(raw, native_symbol, ingest_ts_us)
        except (ValueError, IndexError, KeyError):
            yield _reject(OUT_FIELDS, "PARSE_ERROR", ",".join(raw), **ids)
            continue
        rec["quote_qty_usd"] = usd_notional(rec, prices or {})
        rec["source"] = "binance_vision"
        yield {k: rec.get(k) for k in OUT_FIELDS}


def _no_constant(name: str):
    raise ValueError(f"not JSON: {name}")  # NaN passes "exclusiveMinimum: 0" of the schema


def live_trade_record(line: str, *, prices: Prices | None = None) -> dict:
    """One line of the Kafka archive of canonical.trades.v1 (ING-08 jsonl: one message value per line)."""
    try:
        rec = json.loads(line, parse_constant=_no_constant)
    except ValueError:
        return _reject(OUT_FIELDS, "PARSE_ERROR", line, source="live")
    if not isinstance(rec, dict) or not is_valid(rec, "canonical_trade.v1"):
        return _reject(OUT_FIELDS, "SCHEMA_ERROR", line, source="live")
    rec["quote_qty_usd"] = usd_notional(rec, prices or {})
    rec["source"] = "live"
    return {k: rec.get(k) for k in OUT_FIELDS}


def minute_price_records(content: bytes, native_symbol: str) -> Iterator[dict]:
    """1m klines of a USD-quoted pair (BTCUSDT) → PRICE_OUT_FIELDS records for its base asset (close)."""
    info = symbol_map().get(("binance", native_symbol))
    problem = (
        "UNKNOWN_SYMBOL" if info is None else None if info.quote in USD_QUOTES else "NOT_USD_QUOTED"
    )
    ids = {"native_symbol": native_symbol, "source": KLINES_SOURCE}
    for raw in csv_rows(content):
        if problem:
            yield _reject(PRICE_OUT_FIELDS, problem, **ids)
            continue
        try:
            k = dict(zip(KLINE_COLUMNS, raw, strict=False))
            yield {
                "asset": info.base,
                "minute_ts_us": floor_to_window(epoch_to_us(k["open_time"]), MINUTE),
                "price_usd": float(k["close"]),
                "source": KLINES_SOURCE,
                "native_symbol": native_symbol,
                "reject_reason": None,
                "reject_raw": None,
            }
        except (ValueError, KeyError):
            yield _reject(PRICE_OUT_FIELDS, "PARSE_ERROR", ",".join(raw), **ids)
