"""Binance spot order-book depth stream collector for spoofing detection (ING-13 / P4).

Supports both stream modes via ``cfg.get("depth_stream", "depth20@1000ms")``:
- Partial book depth (``depth20@1000ms``, ``depth20@100ms``): matches R4 ``cg_batch.orderbook``.
  Payload carries ``lastUpdateId``, ``bids``, ``asks`` (no event time ``E``).
- Diff depth (``depth@100ms``): carries ``e="depthUpdate"``, ``E``, ``s``, ``U``, ``u``, ``b``, ``a``.

# VERIFY (Binance Spot WebSocket docs, "Partial Book Depth Streams" & "Diff. Depth Stream"):
# https://developers.binance.com/docs/binance-spot-api-docs/web-socket-streams#partial-book-depth-streams
# Partial depth snapshots do not carry an event timestamp or contiguous per-frame update id step,
# whereas diff depth updates are contiguous when next_U <= prev_u + 1 (and step = u - U + 1).
"""

from __future__ import annotations

from collectors.base import BaseCollector


def _to_int(value: object) -> int | None:
    if isinstance(value, bool):
        return None
    if isinstance(value, int):
        return value
    if isinstance(value, str) and value.strip().isdigit():
        return int(value.strip())
    return None


class BinanceDepthCollector(BaseCollector):
    source = "binance"
    channel = "depth"

    def url(self) -> str:
        stream_suffix = str(self.cfg.get("depth_stream", "depth20@1000ms")).lstrip("@")
        streams = "/".join(f"{s.lower()}@{stream_suffix}" for s in self.native_symbols)
        return f"{self.cfg['ws_url']}?streams={streams}"

    def subscription_error(self, msg: dict) -> str | None:
        if ("code" in msg and "msg" in msg) or msg.get("error") is not None:
            return (
                f"binance depth ws error code={msg.get('code')} "
                f"msg={msg.get('msg') or msg.get('error')}"
            )
        return None

    def is_data_message(self, msg: dict) -> bool:
        data = msg.get("data") if "data" in msg else msg
        if not isinstance(data, dict):
            return False
        if data.get("e") == "depthUpdate":
            return isinstance(data.get("b"), list) or isinstance(data.get("a"), list)
        return (
            "lastUpdateId" in data
            and isinstance(data.get("bids"), list)
            and isinstance(data.get("asks"), list)
        )

    def native_symbol_of(self, msg: dict) -> str | None:
        stream = str(msg.get("stream") or "")
        if "@" in stream:
            return stream.split("@", 1)[0].upper()
        data = msg.get("data") if "data" in msg else msg
        if isinstance(data, dict) and data.get("s"):
            return str(data["s"]).upper()
        return None

    def sequence_steps_of(self, msg: dict) -> list[tuple[int, int]]:
        """Track contiguous diff depth update IDs (U..u); skip partial snapshot lastUpdateId."""
        data = msg.get("data") if "data" in msg else msg
        if not isinstance(data, dict):
            return []
        if "U" in data and "u" in data:
            first_u = _to_int(data.get("U"))
            last_u = _to_int(data.get("u"))
            if first_u is not None and last_u is not None and last_u >= first_u:
                return [(last_u, last_u - first_u + 1)]
        # Partial depth snapshots (e.g. @depth20@1000ms) jump many update IDs between snapshots.
        return []
