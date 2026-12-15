"""AWS Public Blockchain token_transfers rows → OnchainTransfer v1 records (BAT-07), pure and unit-tested.

Rules (docs/source-notes.md §2):
- from/to are 32-byte padded words → cg_batch.sources.evm.normalize_address.
- Only tokens with tracked=true in contracts/reference/token_registry.csv (spam tokens carry values up to 1e202).
- `value` is a double: amount_raw = its integer string (exact for the double, not for amounts > 2^53).
- amount = value / 10^decimals; amount_usd = amount × USD price as of the block minute
  (usd_pegged tokens = 1.0, WETH/ETH = ETH from silver.minute_price, looked back up to PRICE_LOOKBACK_MINUTES).
- status = 'confirmed': the AWS dataset is built from finalized blocks.
  # VERIFY: AWS docs do not state a confirmation depth; a reorged block would simply be absent from the file.
- native ETH value transfers live in `transactions`/`traces` (0.8–3.2 GB/day), outside the local budget.
"""

import math
import re
from collections.abc import Iterable, Iterator, Mapping

from cg_batch.sources.evm import normalize_address
from cryptoguard_common.reference import TokenInfo
from cryptoguard_common.timeutil import floor_to_window

SCHEMA_VERSION = "1.0"
CHAIN = "eth"
MINUTE = 60
PRICE_LOOKBACK_MINUTES = 5
PRICE_ASSET = {"WETH": "ETH", "ETH": "ETH"}  # token_symbol → silver.minute_price asset
SOURCE = "aws_eth"

# Columns read from the Bronze Parquet (block_ts_us is added in Spark from the INT96 block_timestamp).
IN_FIELDS = (
    "token_address",
    "from_address",
    "to_address",
    "value",
    "transaction_hash",
    "log_index",
    "block_number",
    "block_ts_us",
)
SILVER_FIELDS = (
    "event_id",
    "chain",
    "block_number",
    "block_ts_us",
    "tx_hash",
    "log_index",
    "token_address",
    "token_symbol",
    "from_address",
    "to_address",
    "amount_raw",
    "amount",
    "amount_usd",
    "status",
)
OUT_FIELDS = (*SILVER_FIELDS, "ingest_ts_us", "reject_reason")
_TX = re.compile(r"^0x[0-9a-f]{64}$")

# MERGE clauses for silver.onchain_transfers (t = table, s = new rows). The AWS files hold finalized blocks, so
# they overwrite status and block; the live stream (status pending, or retracted after a reorg) changes every row
# but a confirmed one. Both only fill amount_usd, never null it.
_SET_BLOCK = (
    "t.block_number = s.block_number, t.block_ts_us = s.block_ts_us, t.block_ts = s.block_ts"
)
_FILL_USD = "t.amount_usd = coalesce(t.amount_usd, s.amount_usd)"
BATCH_WHEN_MATCHED = (
    "WHEN MATCHED AND (t.status <> s.status OR t.block_number <> s.block_number"
    " OR (t.amount_usd IS NULL AND s.amount_usd IS NOT NULL))"
    f" THEN UPDATE SET t.status = s.status, {_SET_BLOCK}, {_FILL_USD}"
)
STREAM_WHEN_MATCHED = (
    "WHEN MATCHED AND t.status <> 'confirmed' AND (t.status <> s.status OR t.block_number <> s.block_number"
    " OR (t.amount_usd IS NULL AND s.amount_usd IS NOT NULL))"
    f" THEN UPDATE SET t.status = s.status, {_SET_BLOCK}, {_FILL_USD}"
)

Prices = Mapping[tuple[str, int], float]  # (asset, minute_ts_us) → USD


def tracked_tokens(registry: Mapping[str, TokenInfo]) -> dict[str, TokenInfo]:
    return {addr: info for addr, info in registry.items() if info.tracked}


def price_as_of(prices: Prices, asset: str, ts_us: int) -> float | None:
    minute = floor_to_window(ts_us, MINUTE)
    for back in range(PRICE_LOOKBACK_MINUTES + 1):
        price = prices.get((asset, minute - back * MINUTE * 1_000_000))
        if price is not None:
            return price
    return None


def usd_value(info: TokenInfo, amount: float, ts_us: int, prices: Prices) -> float | None:
    if info.usd_pegged:
        return amount
    asset = PRICE_ASSET.get(info.token_symbol)
    price = price_as_of(prices, asset, ts_us) if asset else None
    return None if price is None else amount * price


def _reject(reason: str, **known) -> dict:
    return dict.fromkeys(OUT_FIELDS) | known | {"reject_reason": reason}


def transfer_record(
    row: Mapping, *, tokens: Mapping[str, TokenInfo], prices: Prices, ingest_ts_us: int
) -> dict:
    """One OUT_FIELDS record; reject_reason is set (UNTRACKED_TOKEN, BAD_ADDRESS, BAD_VALUE, BAD_TX) on failure."""
    token = normalize_address(row.get("token_address"))
    info = tokens.get(token) if token else None
    if info is None:
        return _reject("UNTRACKED_TOKEN", token_address=token)
    src, dst = normalize_address(row.get("from_address")), normalize_address(row.get("to_address"))
    tx = str(row.get("transaction_hash") or "").lower()
    known = {"token_address": token, "token_symbol": info.token_symbol}
    if src is None or dst is None:
        return _reject("BAD_ADDRESS", **known)
    if not _TX.match(tx) or row.get("log_index") is None or row.get("block_ts_us") is None:
        return _reject("BAD_TX", **known)
    value = row.get("value")
    if value is None or not math.isfinite(float(value)) or float(value) < 0:
        return _reject("BAD_VALUE", **known)
    amount = float(value) / 10**info.decimals
    ts = int(row["block_ts_us"])
    log_index = int(row["log_index"])
    return {
        "event_id": f"{CHAIN}:{tx}:{log_index}",
        "chain": CHAIN,
        "block_number": int(row["block_number"]),
        "block_ts_us": ts,
        "tx_hash": tx,
        "log_index": log_index,
        "token_address": token,
        "token_symbol": info.token_symbol,
        "from_address": src,
        "to_address": dst,
        "amount_raw": str(int(float(value))),
        "amount": amount,
        "amount_usd": usd_value(info, amount, ts, prices),
        "status": "confirmed",
        "ingest_ts_us": ingest_ts_us,
        "reject_reason": None,
    }


def transfer_records(
    rows: Iterable[Mapping], *, tokens: Mapping[str, TokenInfo], prices: Prices, ingest_ts_us: int
) -> Iterator[dict]:
    for row in rows:
        yield transfer_record(row, tokens=tokens, prices=prices, ingest_ts_us=ingest_ts_us)


def contract_record(rec: Mapping) -> dict:
    """OUT_FIELDS record → onchain_transfer.v1 message (what R2's normalizer emits for the same transfer)."""
    out = {k: rec[k] for k in (*SILVER_FIELDS, "ingest_ts_us")}
    return {"schema_version": SCHEMA_VERSION, **out}


def bronze_prefix(cfg: dict, day: str) -> str:
    """Bronze copy of one AWS day, tracked tokens only (Parquet written by Spark, never rewritten)."""
    return f"{cfg['storage']['bronze_prefix']}/aws_eth/token_transfers/date={day}/"
