"""On-chain ERC-20 Transfer log & newHeads decoder -> OnchainTransfer v1 (ING-11).

Decodes Ethereum `eth_subscribe` logs and newHeads:
- topics[0]: keccak256("Transfer(address,address,uint256)")
- topics[1]: from_address (last 40 hex chars)
- topics[2]: to_address (last 40 hex chars)
- data: uint256 hex -> stored as decimal string `amount_raw`, divided by 10^decimals if token in registry
- unknown token: token_symbol=None, amount=None, amount_usd=None (never guess 18 decimals)
- block_ts_us: resolved from payload `blockTimestamp`, then cached `newHeads` timestamp for block_number,
  falling back to `ingest_ts_us` only if neither is known
- status: pending -> confirmed once head_block_number - block_number + 1 >= required_confirmations;
  reorg (`removed=true`) -> status="retracted"
"""

from __future__ import annotations

from cryptoguard_common.reference import TokenInfo, token_registry
from cryptoguard_common.timeutil import epoch_to_us
from normalizer.adapters import AdapterError, _parse_iso_us

ERC20_TRANSFER_TOPIC0 = "0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef"


def _parse_hex_or_int(value, field_name: str) -> int:
    if isinstance(value, bool):
        raise AdapterError("INVALID_VALUE", f"{field_name} cannot be boolean")
    if isinstance(value, int):
        return value
    if isinstance(value, str):
        s = value.strip().lower()
        try:
            return int(s, 16) if s.startswith("0x") else int(s)
        except ValueError as exc:
            raise AdapterError(
                "INVALID_VALUE", f"invalid integer for {field_name}: {value!r}"
            ) from exc
    raise AdapterError("INVALID_VALUE", f"invalid type for {field_name}")


def _decode_topic_address(topic_hex, field_name: str) -> str:
    if not isinstance(topic_hex, str):
        raise AdapterError("SCHEMA_VIOLATION", f"{field_name} topic is not a string")
    s = topic_hex.strip().lower()
    if s.startswith("0x"):
        s = s[2:]
    if len(s) < 40:
        raise AdapterError("SCHEMA_VIOLATION", f"{field_name} topic too short")
    addr_hex = s[-40:]
    try:
        int(addr_hex, 16)
    except ValueError as exc:
        raise AdapterError("SCHEMA_VIOLATION", f"{field_name} topic is not hex") from exc
    return "0x" + addr_hex


def _normalize_tx_hash(raw_hash) -> str:
    if not isinstance(raw_hash, str):
        raise AdapterError("SCHEMA_VIOLATION", "transactionHash must be a string")
    s = raw_hash.strip().lower()
    if not s.startswith("0x") or len(s) != 66:
        raise AdapterError("SCHEMA_VIOLATION", f"invalid tx_hash: {raw_hash!r}")
    return s


def _normalize_token_addr(raw_addr) -> str:
    if not isinstance(raw_addr, str):
        raise AdapterError("SCHEMA_VIOLATION", "address must be a string")
    s = raw_addr.strip().lower()
    if not s.startswith("0x") or len(s) != 42:
        raise AdapterError("SCHEMA_VIOLATION", f"invalid token address: {raw_addr!r}")
    return s


def parse_new_head(payload: dict) -> tuple[int, int | None]:
    """Extract (block_number, block_ts_us | None) from an eth_subscribe newHeads payload."""
    if not isinstance(payload, dict):
        raise AdapterError("SCHEMA_VIOLATION", "newHeads payload must be a JSON object")
    head_obj = payload
    if isinstance(head_obj.get("params"), dict) and isinstance(
        head_obj["params"].get("result"), dict
    ):
        head_obj = head_obj["params"]["result"]
    if head_obj.get("number") is None:
        raise AdapterError("SCHEMA_VIOLATION", "newHeads missing block number")
    block_number = _parse_hex_or_int(head_obj["number"], "number")
    raw_ts = head_obj.get("timestamp")
    block_ts_us: int | None = None
    if raw_ts is not None:
        if isinstance(raw_ts, str) and "t" in raw_ts.lower() and "-" in raw_ts:
            block_ts_us = _parse_iso_us(raw_ts)
        else:
            block_ts_us = epoch_to_us(_parse_hex_or_int(raw_ts, "timestamp"))
    return block_number, block_ts_us


def onchain_dedup_key(transfer: dict) -> str:
    """Dedup key scoped by `(event_id, block_number, status)` so reorgs & promotions emit cleanly."""
    return f"{transfer['event_id']}:{transfer['block_number']}:{transfer['status']}"


def onchain_pending_dedup_key(transfer: dict) -> str:
    """Return the pending dedup key for a transfer at its block number."""
    return f"{transfer['event_id']}:{transfer['block_number']}:pending"


def promote_confirmed_transfers(
    pending_transfers: dict[str, dict],
    head_block_number: int,
    required_confirmations: int,
    block_timestamps: dict[int, int] | None = None,
) -> list[dict]:
    """Promote pending transfers whose block reached `required_confirmations`."""
    confirmed: list[dict] = []
    ready_ids = [
        event_id
        for event_id, tr in pending_transfers.items()
        if head_block_number - int(tr["block_number"]) + 1 >= required_confirmations
    ]
    for event_id in ready_ids:
        tr = dict(pending_transfers.pop(event_id))
        tr["status"] = "confirmed"
        if block_timestamps and tr["block_number"] in block_timestamps:
            tr["block_ts_us"] = block_timestamps[tr["block_number"]]
        confirmed.append(tr)
    confirmed.sort(key=lambda tr: (tr["block_number"], tr["log_index"]))
    return confirmed


def adapt_eth_transfer(
    payload: dict,
    ingest_ts_us: int,
    *,
    head_block_number: int | None = None,
    block_timestamps: dict[int, int] | None = None,
    required_confirmations: int = 12,
    registry: dict[str, TokenInfo] | None = None,
) -> dict:
    """Decode one ERC-20 Transfer log dict into an OnchainTransfer v1 dict."""
    if not isinstance(payload, dict):
        raise AdapterError("SCHEMA_VIOLATION", "onchain payload must be a JSON object")
    if isinstance(payload.get("params"), dict) and isinstance(
        payload["params"].get("result"), dict
    ):
        payload = payload["params"]["result"]

    for req in ("address", "transactionHash", "blockNumber", "logIndex", "topics"):
        if payload.get(req) is None:
            raise AdapterError("SCHEMA_VIOLATION", f"eth log missing required field {req!r}")

    token_address = _normalize_token_addr(payload["address"])
    tx_hash = _normalize_tx_hash(payload["transactionHash"])
    block_number = _parse_hex_or_int(payload["blockNumber"], "blockNumber")
    log_index = _parse_hex_or_int(payload["logIndex"], "logIndex")

    raw_topics = payload["topics"]
    if not isinstance(raw_topics, list) or len(raw_topics) < 3:
        raise AdapterError("SCHEMA_VIOLATION", "eth log topics must have at least 3 elements")
    topic0 = str(raw_topics[0]).strip().lower()
    if topic0 != ERC20_TRANSFER_TOPIC0:
        raise AdapterError("SCHEMA_VIOLATION", f"unexpected event topic0 {topic0}")

    from_address = _decode_topic_address(raw_topics[1], "from_address")
    to_address = _decode_topic_address(raw_topics[2], "to_address")

    raw_data = str(payload.get("data", "0x0")).strip().lower()
    raw_amount_int = 0 if raw_data in ("", "0x") else _parse_hex_or_int(raw_data, "data")
    if raw_amount_int < 0:
        raise AdapterError("INVALID_VALUE", "negative transfer amount")

    reg = registry if registry is not None else token_registry()
    token_info = reg.get(token_address)
    if token_info is not None:
        token_symbol: str | None = token_info.token_symbol
        amount: float | None = raw_amount_int / float(10**token_info.decimals)
        amount_usd: float | None = amount if token_info.usd_pegged else None
    else:
        token_symbol = None
        amount = None
        amount_usd = None

    if payload.get("blockTimestamp") is not None:
        bt = payload["blockTimestamp"]
        if isinstance(bt, str) and "t" in bt.lower() and "-" in bt:
            block_ts_us = _parse_iso_us(bt)
        else:
            block_ts_us = epoch_to_us(_parse_hex_or_int(bt, "blockTimestamp"))
    elif block_timestamps is not None and block_number in block_timestamps:
        block_ts_us = block_timestamps[block_number]
    else:
        block_ts_us = ingest_ts_us

    removed = bool(payload.get("removed", False))
    if removed:
        status = "retracted"
    else:
        if payload.get("confirmations") is not None:
            confirmations = _parse_hex_or_int(payload["confirmations"], "confirmations")
        elif payload.get("headBlockNumber") is not None:
            head_num = _parse_hex_or_int(payload["headBlockNumber"], "headBlockNumber")
            confirmations = max(0, head_num - block_number + 1)
        elif head_block_number is not None:
            confirmations = max(0, head_block_number - block_number + 1)
        else:
            confirmations = 1
        status = "confirmed" if confirmations >= required_confirmations else "pending"

    return {
        "schema_version": "1.0",
        "event_id": f"eth:{tx_hash}:{log_index}",
        "chain": "eth",
        "block_number": block_number,
        "block_ts_us": block_ts_us,
        "tx_hash": tx_hash,
        "log_index": log_index,
        "token_address": token_address,
        "token_symbol": token_symbol,
        "from_address": from_address,
        "to_address": to_address,
        "amount_raw": str(raw_amount_int),
        "amount": amount,
        "amount_usd": amount_usd,
        "status": status,
        "ingest_ts_us": ingest_ts_us,
    }
