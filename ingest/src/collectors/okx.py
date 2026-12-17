"""OKX public trades channel (ING-04).

Docs: https://www.okx.com/docs-v5/en/#order-book-trading-market-data-ws-trades-channel
Subscribe: {"op":"subscribe","args":[{"channel":"trades","instId":"BTC-USDT"}, ...]}
Data:      {"arg":{"channel":"trades","instId":"BTC-USDT"},"data":[{...}, ...]}
OKX expects the client to send the text 'ping' if no message for < 30s and replies with 'pong'.
In the aggregated `trades` channel, each item's `tradeId` is the newest trade in an aggregated
bucket of `count` trades, so `tradeId` advances by `count` (observed in live capture).
"""

import asyncio

from collectors.base import BaseCollector


class OkxCollector(BaseCollector):
    source = "okx"
    channel = "trade"

    def __init__(self, cfg: dict, native_symbols: list[str], sink, topic: str):
        super().__init__(cfg, native_symbols, sink, topic)
        ws_url = str(cfg.get("ws_url", ""))
        default_channel = "trades-all" if "/business" in ws_url else "trades"
        self.okx_channel = str(cfg.get("channel") or default_channel)

    def url(self) -> str:
        return self.cfg["ws_url"]

    def subscribe_messages(self) -> list[dict]:
        return [
            {
                "op": "subscribe",
                "args": [{"channel": self.okx_channel, "instId": s} for s in self.native_symbols],
            }
        ]

    def subscription_error(self, msg: dict) -> str | None:
        if msg.get("event") == "error":
            return f"okx subscribe/ws error code={msg.get('code')} msg={msg.get('msg')}"
        return None

    def is_control_text(self, raw: str) -> bool:
        return raw.strip().lower() == "pong"

    def is_data_message(self, msg: dict) -> bool:
        return "data" in msg and msg.get("arg", {}).get("channel") in ("trades", "trades-all")

    def native_symbol_of(self, msg: dict) -> str | None:
        return msg.get("arg", {}).get("instId")

    def sequence_steps_of(self, msg: dict) -> list[tuple[int, int]]:
        items = msg.get("data")
        if not isinstance(items, list) or not items:
            return []
        steps: list[tuple[int, int]] = []
        for item in items:
            if not isinstance(item, dict):
                continue
            tid = item.get("tradeId")
            if isinstance(tid, int) or (isinstance(tid, str) and tid.isdigit()):
                raw_cnt = item.get("count", 1)
                cnt = (
                    int(raw_cnt)
                    if isinstance(raw_cnt, int) or (isinstance(raw_cnt, str) and raw_cnt.isdigit())
                    else 1
                )
                steps.append((int(tid), max(1, cnt)))
        steps.sort(key=lambda pair: pair[0])
        return steps

    async def heartbeat(self, ws) -> None:
        while True:
            await asyncio.sleep(20)
            await ws.send("ping")
