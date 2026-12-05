"""WebSocket /ws/alerts broadcaster backed by Kafka alerts.v1 with Mongo polling fallback."""

from __future__ import annotations

import asyncio
import json
import threading
import time
import uuid
from collections import deque
from collections.abc import Callable
from typing import Any

from fastapi import APIRouter, WebSocket, WebSocketDisconnect

from cryptoguard_common.config import load_config
from cryptoguard_common.kafka_io import is_real_error, make_consumer
from cryptoguard_common.log import get_logger
from cryptoguard_common.metrics import Gauge

log = get_logger("cg_serving.ws")
WS_CLIENTS = Gauge("cg_api_ws_clients", "Connected WebSocket /ws/alerts clients")


class AlertBroadcaster:
    def __init__(self, repo_provider: Callable[[], Any], poll_interval_s: float = 2.0) -> None:
        self._repo_provider = repo_provider
        self._poll_interval_s = poll_interval_s
        self._clients: set[WebSocket] = set()
        self._loop: asyncio.AbstractEventLoop | None = None
        self._stop_event = threading.Event()
        self._thread: threading.Thread | None = None
        self._seen_ids: deque[str] = deque(maxlen=1000)
        self.mode: str = "idle"
        self.kafka_ok: bool = False
        self.kafka_detail: str = "not checked"

    async def connect(self, ws: WebSocket) -> None:
        await ws.accept()
        self._clients.add(ws)
        WS_CLIENTS.set(len(self._clients))

    def disconnect(self, ws: WebSocket) -> None:
        self._clients.discard(ws)
        WS_CLIENTS.set(len(self._clients))

    async def broadcast(self, alert_doc: dict[str, Any]) -> None:
        if not self._clients:
            return
        dead: list[WebSocket] = []
        for ws in list(self._clients):
            try:
                await ws.send_json(alert_doc)
            except Exception:  # noqa: BLE001
                dead.append(ws)
        for ws in dead:
            self.disconnect(ws)

    def _emit_from_thread(self, alert_doc: dict[str, Any]) -> None:
        aid = str(alert_doc.get("alert_id") or "")
        if aid:
            if aid in self._seen_ids:
                return
            self._seen_ids.append(aid)
        if self._loop and not self._loop.is_closed():
            asyncio.run_coroutine_threadsafe(self.broadcast(alert_doc), self._loop)

    def _run_loop(self) -> None:
        cfg = load_config()
        consumer = None
        try:
            consumer = make_consumer(f"api-ws-{uuid.uuid4().hex[:8]}", ["alerts.v1"], cfg=cfg)
            self.mode = "kafka"
            self.kafka_ok = True
            self.kafka_detail = "connected"
        except Exception as exc:  # noqa: BLE001
            self.mode = "mongo_poll"
            self.kafka_ok = False
            self.kafka_detail = str(exc)

        while not self._stop_event.is_set():
            if consumer is not None:
                msg = consumer.poll(0.5)
                if msg is not None and not msg.error():
                    try:
                        self._emit_from_thread(json.loads(msg.value()))
                    except Exception:  # noqa: BLE001
                        pass
                elif msg is not None and is_real_error(msg.error()):
                    self.mode = "mongo_poll"
                    consumer.close()
                    consumer = None
            else:
                try:
                    for item in reversed(self._repo_provider().list_alerts(limit=20)):
                        self._emit_from_thread(item)
                except Exception:  # noqa: BLE001
                    pass
                time.sleep(self._poll_interval_s)
        if consumer is not None:
            consumer.close()

    def start(self, loop: asyncio.AbstractEventLoop) -> None:
        if self._thread and self._thread.is_alive():
            return
        self._loop = loop
        self._stop_event.clear()
        self._thread = threading.Thread(target=self._run_loop, name="ws-alert-broadcaster", daemon=True)
        self._thread.start()

    def stop(self) -> None:
        self._stop_event.set()
        if self._thread and self._thread.is_alive():
            self._thread.join(timeout=2.0)


def create_ws_router(broadcaster: AlertBroadcaster) -> APIRouter:
    router = APIRouter()

    @router.websocket("/ws/alerts")
    async def ws_alerts(ws: WebSocket) -> None:
        await broadcaster.connect(ws)
        try:
            while True:
                await ws.receive_text()
        except WebSocketDisconnect:
            broadcaster.disconnect(ws)

    return router
