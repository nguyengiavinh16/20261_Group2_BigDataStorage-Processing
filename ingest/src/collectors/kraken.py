"""Kraken WebSocket v2 'trade' channel (ING-12, phase P4).

URL: wss://ws.kraken.com/v2
Subscribe: {"method":"subscribe","params":{"channel":"trade","symbol":["BTC/USD"],"snapshot":false}}
Data: {"channel":"trade","type":"update","data":[{"symbol":"BTC/USD","side":"buy","price":...,"qty":...,
       "ord_type":"market","trade_id":...,"timestamp":"...Z"}]}. 'side' = taker side.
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

    def sequence_id_of(self, msg: dict) -> int | None:
        items = msg.get("data")
        if isinstance(items, list) and items and isinstance(items[-1], dict):
            tid = items[-1].get("trade_id")
            return int(tid) if isinstance(tid, int) or (isinstance(tid, str) and tid.isdigit()) else None
        return None
