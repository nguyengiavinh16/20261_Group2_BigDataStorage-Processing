"""Binance order-book depth collector (@depth20@1000ms) for Spoofing/Layering detection."""

from __future__ import annotations

from collectors.base import BaseCollector


class BinanceDepthCollector(BaseCollector):
    """Collect 20-level bid/ask order-book snapshots every 1s from Binance Spot WS."""

    source = "binance"
    channel = "depth"

    def url(self) -> str:
        streams = "/".join(f"{s.lower()}@depth20@1000ms" for s in self.native_symbols)
        base = self.cfg["ws_url"].rstrip("/")
        sep = "&" if "?" in base else "?"
        return f"{base}{sep}streams={streams}"

    def is_data_message(self, msg: dict) -> bool:
        payload = msg.get("data") if isinstance(msg.get("data"), dict) else msg
        if not isinstance(payload, dict):
            return False
        return "bids" in payload or "b" in payload

    def native_symbol_of(self, msg: dict) -> str | None:
        stream_name = str(msg.get("stream") or "")
        if "@" in stream_name:
            return stream_name.split("@", 1)[0].upper()
        payload = msg.get("data") if isinstance(msg.get("data"), dict) else msg
        if isinstance(payload, dict) and payload.get("s"):
            return str(payload["s"]).upper()
        return None
