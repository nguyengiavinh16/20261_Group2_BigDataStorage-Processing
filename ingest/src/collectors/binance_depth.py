"""Binance order-book depth stream (@depth20@1000ms) for spoofing detection (ING-13).

Partial book depth snapshots (`@depth20@1000ms`) emit `lastUpdateId`, which advances by the total
number of book mutations between 1-second snapshots rather than by +1, so snapshot `lastUpdateId`
must not be fed to contiguous +1 gap tracking. Differential depth (`depthUpdate` with `U`/`u`)
tracks contiguous update spans `[U, u]` when present.
"""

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

    def sequence_steps_of(self, msg: dict) -> list[tuple[int, int]]:
        data = msg.get("data") if "data" in msg else msg
        if not isinstance(data, dict):
            return []
        if data.get("e") == "depthUpdate":
            first_u, final_u = data.get("U"), data.get("u")
            if isinstance(first_u, int) and isinstance(final_u, int) and final_u >= first_u:
                return [(final_u, final_u - first_u + 1)]
        return []
