"""Coinbase Exchange 'matches' channel (ING-12, phase P4).

Docs: https://docs.cdp.coinbase.com/exchange/docs/websocket-channels#match
URL: wss://ws-feed.exchange.coinbase.com
Subscribe: {"type":"subscribe","product_ids":["BTC-USD"],"channels":["matches"]}
Data: {"type":"match"|"last_match", "trade_id":..., "side":"sell", "size":"...", "price":"...",
       "product_id":"BTC-USD", "sequence":..., "time":"2026-...Z"}.
NOTE: 'side' is the MAKER side (normalizer inverts it). Use 'trade_id' (not L3 'sequence') for gap tracking.
"""

from collectors.base import BaseCollector


class CoinbaseCollector(BaseCollector):
    source = "coinbase"
    channel = "trade"

    def url(self) -> str:
        return self.cfg["ws_url"]

    def subscribe_messages(self) -> list[dict]:
        return [{"type": "subscribe", "product_ids": self.native_symbols, "channels": ["matches"]}]

    def subscription_error(self, msg: dict) -> str | None:
        if msg.get("type") == "error":
            return f"coinbase error message={msg.get('message')} reason={msg.get('reason')}"
        return None

    def is_data_message(self, msg: dict) -> bool:
        return msg.get("type") in ("match", "last_match") and bool(msg.get("product_id"))

    def native_symbol_of(self, msg: dict) -> str | None:
        pid = msg.get("product_id")
        return str(pid).upper() if pid else None

    def sequence_id_of(self, msg: dict) -> int | None:
        tid = msg.get("trade_id")
        return (
            int(tid) if isinstance(tid, int) or (isinstance(tid, str) and tid.isdigit()) else None
        )
