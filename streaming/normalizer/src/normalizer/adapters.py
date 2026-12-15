"""Per-exchange adapters: RawEnvelope payload -> list of CanonicalTrade v1 dicts (ING-05).

Each adapter is a pure function `(payload: dict, ingest_ts_us: int) -> list[dict]` and raises AdapterError
with a DLQ error_type when the message cannot be normalized. Side semantics are verified against official
exchange documentation and covered by unit tests using real captured samples (ING-01).
"""

import math
from collections.abc import Callable

from cryptoguard_common.reference import USD_QUOTES, symbol_map
from cryptoguard_common.timeutil import epoch_to_us, iso_to_us


class AdapterError(Exception):
    def __init__(self, error_type: str, message: str):
        super().__init__(message)
        self.error_type = error_type


def _parse_iso_us(raw: str) -> int:
    """Delegate ISO-8601 parsing to timeutil.iso_to_us with fallback for trailing 'Z' fractions."""
    text = str(raw).strip()
    try:
        return iso_to_us(text)
    except ValueError:
        if text.endswith(("Z", "z")) and "." in text:
            return iso_to_us(text[:-1])
        raise


def _trade(
    exchange: str,
    native_symbol: str,
    trade_id,
    price,
    qty,
    taker_side: str,
    event_ts_us: int,
    ingest_ts_us: int,
    replay_run_id: str | None,
) -> dict:
    info = symbol_map().get((exchange, native_symbol))
    if info is None:
        raise AdapterError(
            "UNKNOWN_SYMBOL", f"{exchange} native symbol {native_symbol} not in symbol_map"
        )
    if isinstance(price, bool) or isinstance(qty, bool):
        raise AdapterError("INVALID_VALUE", f"price/qty cannot be boolean: {price!r}/{qty!r}")
    try:
        price_f, qty_f = float(price), float(qty)
    except (TypeError, ValueError) as exc:
        raise AdapterError("INVALID_VALUE", f"price/qty not numeric: {price!r}/{qty!r}") from exc
    if not (math.isfinite(price_f) and math.isfinite(qty_f)) or price_f <= 0 or qty_f <= 0:
        raise AdapterError("INVALID_VALUE", f"non-positive or non-finite price/qty: {price_f}/{qty_f}")
    quote_qty = price_f * qty_f
    return {
        "schema_version": "1.0",
        "event_id": f"{exchange}:{native_symbol}:{trade_id}",
        "exchange": exchange,
        "symbol": info.symbol,
        "base": info.base,
        "quote": info.quote,
        "native_symbol": native_symbol,
        "trade_id": str(trade_id),
        "price": price_f,
        "qty": qty_f,
        "quote_qty": quote_qty,
        "quote_qty_usd": quote_qty if info.quote in USD_QUOTES else None,
        "taker_side": taker_side,
        "event_ts_us": event_ts_us,
        "ingest_ts_us": ingest_ts_us,
        "replay_run_id": replay_run_id,
    }


def binance(payload: dict, ingest_ts_us: int, replay_run_id: str | None = None) -> list[dict]:
    """Binance Spot WS Trade Streams: m=true means buyer is market maker -> taker sold."""
    data = payload.get("data", payload)
    if not isinstance(data, dict) or data.get("e") != "trade":
        raise AdapterError(
            "SCHEMA_VIOLATION",
            f"unexpected binance event type {data.get('e') if isinstance(data, dict) else type(data).__name__!r}",
        )
    try:
        # Verified in Binance Spot WS docs (Trade Streams): m=true -> buyer is maker -> taker_side='sell'
        side = "sell" if data["m"] else "buy"
        return [
            _trade(
                "binance",
                data["s"],
                data["t"],
                data["p"],
                data["q"],
                side,
                epoch_to_us(data["T"]),
                ingest_ts_us,
                replay_run_id,
            )
        ]
    except KeyError as exc:
        raise AdapterError("SCHEMA_VIOLATION", f"binance trade missing field {exc}") from exc


def okx(payload: dict, ingest_ts_us: int, replay_run_id: str | None = None) -> list[dict]:
    """OKX v5 WS `trades` channel: `side` is the taker's direction (`buy` or `sell`)."""
    items = payload.get("data")
    if not isinstance(items, list) or not items:
        raise AdapterError("SCHEMA_VIOLATION", "okx payload missing non-empty data list")
    try:
        return [
            # Verified in OKX v5 WS docs (trades channel): `side` is taker side directly
            _trade(
                "okx",
                d["instId"],
                d["tradeId"],
                d["px"],
                d["sz"],
                d["side"],
                epoch_to_us(d["ts"]),
                ingest_ts_us,
                replay_run_id,
            )
            for d in items
        ]
    except (KeyError, TypeError) as exc:
        raise AdapterError("SCHEMA_VIOLATION", f"okx trade missing field {exc}") from exc


def coinbase(payload: dict, ingest_ts_us: int, replay_run_id: str | None = None) -> list[dict]:
    """Coinbase Exchange WS `matches` channel: `side` is MAKER side -> invert for taker_side."""
    if payload.get("type") not in ("match", "last_match"):
        raise AdapterError("SCHEMA_VIOLATION", f"unexpected coinbase type {payload.get('type')!r}")
    try:
        # Verified in Coinbase Exchange WS docs (matches channel): `side` is resting maker side
        maker_side = payload["side"]
        taker = {"buy": "sell", "sell": "buy"}.get(maker_side, "unknown")
        return [
            _trade(
                "coinbase",
                payload["product_id"],
                payload["trade_id"],
                payload["price"],
                payload["size"],
                taker,
                _parse_iso_us(payload["time"]),
                ingest_ts_us,
                replay_run_id,
            )
        ]
    except KeyError as exc:
        raise AdapterError("SCHEMA_VIOLATION", f"coinbase trade missing field {exc}") from exc


def kraken(payload: dict, ingest_ts_us: int, replay_run_id: str | None = None) -> list[dict]:
    """Kraken WS v2 `trade` channel: `side` is taker side; symbols use ISO `BASE/QUOTE` (BTC/USD)."""
    if payload.get("channel") != "trade":
        raise AdapterError(
            "SCHEMA_VIOLATION", f"unexpected kraken channel {payload.get('channel')!r}"
        )
    items = payload.get("data")
    if not isinstance(items, list) or not items:
        raise AdapterError("SCHEMA_VIOLATION", "kraken payload missing non-empty data list")
    try:
        # Verified in Kraken WS v2 docs (trade channel): `side` is taker side directly
        return [
            _trade(
                "kraken",
                d["symbol"],
                d["trade_id"],
                d["price"],
                d["qty"],
                d["side"],
                _parse_iso_us(d["timestamp"]),
                ingest_ts_us,
                replay_run_id,
            )
            for d in items
        ]
    except (KeyError, TypeError) as exc:
        raise AdapterError("SCHEMA_VIOLATION", f"kraken trade missing field {exc}") from exc


ADAPTERS: dict[str, Callable[..., list[dict]]] = {
    "binance": binance,
    "okx": okx,
    "coinbase": coinbase,
    "kraken": kraken,
}
