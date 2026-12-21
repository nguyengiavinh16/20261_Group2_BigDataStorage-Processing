"""Kraken WebSocket v2 'trade' channel (ING-12, phase P4).

Docs: https://docs.kraken.com/api/docs/websocket-v2/trade
URL: wss://ws.kraken.com/v2 (uses ISO symbols such as 'BTC/USD', not legacy 'XBT/USD')
Subscribe: {"method":"subscribe","params":{"channel":"trade","symbol":["BTC/USD"],"snapshot":false}}
Data: {"channel":"trade","type":"update","data":[{"symbol":"BTC/USD","side":"buy","price":...,"qty":...,
       "ord_type":"limit","trade_id":...,"timestamp":"...Z"}]}. 'side' = taker side.
"""

from collectors.base import BaseCollector


class KrakenCollector(BaseCollector):
    source = "kraken"
    channel = "trade"

    def url(self) -> str:
        return self.cfg["ws_url"]

    def subscribe_messages(self) -> list[dict]:
        return [
            {
                "method": "subscribe",
                "params": {"channel": "trade", "symbol": self.native_symbols, "snapshot": False},
            }
        ]

    def subscription_error(self, msg: dict) -> str | None:
        if msg.get("success") is False or msg.get("error"):
            return f"kraken error method={msg.get('method')} error={msg.get('error')}"
        return None

    def is_data_message(self, msg: dict) -> bool:
        return (
            msg.get("channel") == "trade"
            and msg.get("type") in ("update", "snapshot")
            and isinstance(msg.get("data"), list)
            and len(msg["data"]) > 0
        )

    def native_symbol_of(self, msg: dict) -> str | None:
        items = msg.get("data")
        if isinstance(items, list) and items and isinstance(items[0], dict):
            sym = items[0].get("symbol")
            return str(sym).upper() if sym else None
        return None

    def sequence_steps_of(self, msg: dict) -> list[tuple[int, int]]:
        items = msg.get("data")
        if not isinstance(items, list) or not items:
            return []
        steps: list[tuple[int, int]] = []
        for item in items:
            if not isinstance(item, dict):
                continue
            tid = item.get("trade_id")
            if isinstance(tid, int) or (isinstance(tid, str) and tid.isdigit()):
                steps.append((int(tid), 1))
        steps.sort(key=lambda pair: pair[0])
        return steps
