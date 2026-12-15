"""Collector framework (ING-02). One subclass per source; this base owns connection lifecycle.

Responsibilities:
- connect, subscribe, keep alive, rotate the connection before the exchange's hard limit (Binance: 24h),
- reconnect with exponential backoff + jitter,
- track per-symbol sequence gaps (trade_id / update_id) without failing on out-of-order replays,
- wrap every data message in a RawEnvelope v1 (unchanged payload) and hand it to a sink (Kafka in prod,
  a list in tests),
- expose Prometheus metrics.

Subclasses implement only the source-specific parts (URL, subscribe messages, how to recognise data
messages and extract the native symbol, heartbeat, optional sequence steps).
"""

import asyncio
import contextlib
import json
import random
import socket
import uuid
from abc import ABC, abstractmethod
from collections.abc import Callable

from prometheus_client import Counter, Gauge

from cryptoguard_common.log import get_logger
from cryptoguard_common.timeutil import now_us

MESSAGES = Counter("cg_collector_messages_total", "Data messages received", ["source"])
NON_DATA = Counter("cg_collector_control_messages_total", "Acks/heartbeats/other", ["source"])
RECONNECTS = Counter("cg_collector_reconnects_total", "Reconnects", ["source", "reason"])
GAPS = Counter("cg_collector_gaps_total", "Detected sequence gaps on source feed", ["source"])
CONNECTED = Gauge("cg_collector_connected", "WebSocket connection state (1=up, 0=down)", ["source"])
LAST_MESSAGE = Gauge(
    "cg_collector_last_message_ts_seconds", "Wall clock of last data message", ["source"]
)

Sink = Callable[[str, str | None, dict], None]  # (topic, key, envelope) -> None


class GapTracker:
    """Tracks monotonic sequence IDs (e.g. trade_id) per key and reports missing gaps."""

    def __init__(self) -> None:
        self._last_seq: dict[str, int] = {}

    def observe(self, key: str, seq_id: int | None, step: int = 1) -> int:
        """Record a new sequence id (covering `step` underlying events) and return gap size."""
        if seq_id is None:
            return 0
        expected_step = max(1, int(step))
        prev = self._last_seq.get(key)
        if prev is None:
            self._last_seq[key] = seq_id
            return 0
        if seq_id > prev + expected_step:
            gap = seq_id - prev - expected_step
            self._last_seq[key] = seq_id
            return gap
        if seq_id > prev:
            self._last_seq[key] = seq_id
        return 0


def make_envelope(
    *,
    source: str,
    channel: str,
    native_symbol: str | None,
    payload: dict | str,
    collector_id: str,
    conn_id: str,
    seq: int,
    ingest_ts_us: int | None = None,
    replay_run_id: str | None = None,
) -> dict:
    """Build a RawEnvelope v1. Pure function (unit-tested against the schema)."""
    return {
        "schema_version": "1.0",
        "source": source,
        "channel": channel,
        "native_symbol": native_symbol,
        "ingest_ts_us": ingest_ts_us if ingest_ts_us is not None else now_us(),
        "collector_id": collector_id,
        "conn_id": conn_id,
        "seq": seq,
        "replay_run_id": replay_run_id,
        "payload": payload,
    }


class BaseCollector(ABC):
    source: str = ""
    channel: str = "trade"

    def __init__(self, cfg: dict, native_symbols: list[str], sink: Sink, topic: str):
        self.cfg = cfg
        self.native_symbols = native_symbols
        self.sink = sink
        self.topic = topic
        self.collector_id = socket.gethostname()
        self.log = get_logger(f"collector.{self.source}")
        self.max_connection_seconds = float(cfg.get("max_connection_hours", 23)) * 3600
        self.gap_tracker = GapTracker()

    # ---- source-specific -------------------------------------------------
    @abstractmethod
    def url(self) -> str: ...

    def subscribe_messages(self) -> list[dict]:
        """Messages sent right after connecting (empty if subscription is in the URL)."""
        return []

    @abstractmethod
    def is_data_message(self, msg: dict) -> bool: ...

    @abstractmethod
    def native_symbol_of(self, msg: dict) -> str | None: ...

    def is_control_text(self, raw: str) -> bool:
        """Override when the source sends plain-text heartbeats (e.g. OKX 'pong')."""
        return False

    def channel_of(self, msg: dict) -> str:
        """Logical channel inside the source (override when one connection carries multiple)."""
        return self.channel

    def kafka_key_of(self, msg: dict) -> str | None:
        """Kafka message key (defaults to native_symbol)."""
        return self.native_symbol_of(msg)

    def sequence_id_of(self, msg: dict) -> int | None:
        """Optional monotonic trade/update sequence id for gap detection."""
        return None

    def sequence_steps_of(self, msg: dict) -> list[tuple[int, int]]:
        """Return ordered `(seq_id, step)` pairs for gap detection."""
        seq_id = self.sequence_id_of(msg)
        return [(seq_id, 1)] if seq_id is not None else []

    async def heartbeat(self, ws) -> None:
        """Override when the source needs app-level pings (e.g. OKX expects 'ping' text < 30s)."""
        return None

    # ---- generic -----------------------------------------------------------
    def handle_raw(self, raw: str, conn_id: str, seq: int) -> bool:
        """Parse one frame, publish if it is data. Returns True if published."""
        if self.is_control_text(raw):
            NON_DATA.labels(self.source).inc()
            return False

        try:
            msg: dict | str = json.loads(raw)
        except json.JSONDecodeError:
            msg = raw  # keep it: the normalizer will DLQ it with PARSE_ERROR
        if isinstance(msg, dict) and not self.is_data_message(msg):
            NON_DATA.labels(self.source).inc()
            return False

        if isinstance(msg, dict):
            native = self.native_symbol_of(msg)
            channel = self.channel_of(msg)
            key = self.kafka_key_of(msg)
            gap_key = key or native or channel
            total_gap = 0
            for seq_id, step in self.sequence_steps_of(msg):
                total_gap += self.gap_tracker.observe(gap_key, seq_id, step=step)
            if total_gap > 0:
                GAPS.labels(self.source).inc(total_gap)
                self.log.warning(
                    f"detected {total_gap} missing sequence(s) for {self.source}:{gap_key}"
                )
        else:
            native = None
            channel = self.channel
            key = None

        envelope = make_envelope(
            source=self.source,
            channel=channel,
            native_symbol=native,
            payload=msg,
            collector_id=self.collector_id,
            conn_id=conn_id,
            seq=seq,
        )
        self.sink(self.topic, key, envelope)
        MESSAGES.labels(self.source).inc()
        LAST_MESSAGE.labels(self.source).set(envelope["ingest_ts_us"] / 1e6)
        return True

    async def run_forever(self, duration_seconds: float | None = None) -> None:
        import websockets  # imported lazily so unit tests don't need it

        backoff = 1.0
        loop = asyncio.get_running_loop()
        deadline = (loop.time() + duration_seconds) if duration_seconds is not None else None

        while True:
            if deadline is not None and loop.time() >= deadline:
                CONNECTED.labels(self.source).set(0)
                return

            conn_id = f"{self.source[:2]}-{uuid.uuid4().hex[:8]}"
            try:
                async with websockets.connect(self.url(), ping_interval=20, max_size=2**22) as ws:
                    CONNECTED.labels(self.source).set(1)
                    for sub in self.subscribe_messages():
                        await ws.send(json.dumps(sub))
                    self.log.info(
                        f"connected conn_id={conn_id} symbols={len(self.native_symbols)}"
                    )
                    backoff = 1.0
                    hb = asyncio.create_task(self.heartbeat(ws))
                    timeout = self.max_connection_seconds
                    if deadline is not None:
                        timeout = min(timeout, max(0.05, deadline - loop.time()))
                    try:
                        await asyncio.wait_for(self._consume(ws, conn_id), timeout=timeout)
                    except asyncio.TimeoutError:
                        if deadline is not None and loop.time() >= deadline:
                            self.log.info(f"stopping after duration_seconds={duration_seconds}")
                            return
                        RECONNECTS.labels(self.source, "rotation").inc()
                        self.log.info(f"rotating connection conn_id={conn_id}")
                    finally:
                        CONNECTED.labels(self.source).set(0)
                        hb.cancel()
                        with contextlib.suppress(asyncio.CancelledError):
                            await hb
            except asyncio.CancelledError:
                CONNECTED.labels(self.source).set(0)
                raise
            except Exception as exc:  # noqa: BLE001 - any network error → reconnect
                CONNECTED.labels(self.source).set(0)
                RECONNECTS.labels(self.source, type(exc).__name__).inc()
                self.log.warning(f"connection error {exc!r}; retry in {backoff:.1f}s")
                sleep_s = backoff + random.uniform(0, backoff / 2)
                if deadline is not None:
                    remaining = deadline - loop.time()
                    if remaining <= 0:
                        return
                    sleep_s = min(sleep_s, remaining)
                await asyncio.sleep(sleep_s)
                backoff = min(backoff * 2, 60.0)

    async def _consume(self, ws, conn_id: str) -> None:
        seq = 0
        async for raw in ws:
            if self.handle_raw(
                raw if isinstance(raw, str) else raw.decode("utf-8", "replace"), conn_id, seq
            ):
                seq += 1
