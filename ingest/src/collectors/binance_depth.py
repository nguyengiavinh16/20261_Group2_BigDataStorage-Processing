"""Binance order-book depth snapshot stream (@depth20@1000ms) for spoofing detection (ING-13)."""

from collectors.base import BaseCollector


class BinanceDepthCollector(BaseCollector):
    source = "binance"
    channel = "depth"

    def url(self) -> str:
        streams = "/".join(f"{s.lower()}@depth20@1000ms" for s in self.native_symbols)
        return f"{self.cfg['ws_url']}?streams={streams}"

    def is_data_message(self, msg: dict) -> bool:
        data = msg.get("data") if "data" in msg else msg
        return isinstance(data, dict) and ("bids" in data or "b" in data)

    def native_symbol_of(self, msg: dict) -> str | None:
        stream = str(msg.get("stream") or "")
        if "@" in stream:
            return stream.split("@", 1)[0].upper()
        data = msg.get("data") if "data" in msg else msg
        if isinstance(data, dict) and data.get("s"):
            return str(data["s"]).upper()
        return None

    def sequence_id_of(self, msg: dict) -> int | None:
        data = msg.get("data") if "data" in msg else msg
        if not isinstance(data, dict):
            return None
        uid = data.get("lastUpdateId") or data.get("u")
        return int(uid) if isinstance(uid, int) or (isinstance(uid, str) and uid.isdigit()) else None
