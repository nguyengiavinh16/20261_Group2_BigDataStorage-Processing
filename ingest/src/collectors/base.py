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
import inspect
import json
import random
import socket
import uuid
from abc import ABC, abstractmethod
from collections.abc import Awaitable, Callable

from prometheus_client import Counter, Gauge

from cryptoguard_common.log import get_logger
from cryptoguard_common.timeutil import now_us

MESSAGES = Counter("cg_collector_messages_total", "Data messages received", ["source"])
NON_DATA = Counter("cg_collector_control_messages_total", "Acks/heartbeats/other", ["source"])
RECONNECTS = Counter("cg_collector_reconnects_total", "Reconnects", ["source", "reason"])
GAPS = Counter("cg_collector_gaps_total", "Detected sequence gaps on source feed", ["source"])
DELIVERY_ERRORS = Counter(
    "cg_collector_delivery_errors_total", "Kafka delivery failures", ["source"]
)
CONNECTED = Gauge("cg_collector_connected", "WebSocket connection state (1=up, 0=down)", ["source"])
LAST_MESSAGE = Gauge(
    "cg_collector_last_message_ts_seconds", "Wall clock of last data message", ["source"]
)

Sink = Callable[[str, str | None, dict], None | Awaitable[None]]  # (topic, key, envelope)


class SubscriptionError(RuntimeError):
    """Raised when an exchange/RPC rejects a subscription or reports a stream error."""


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
        self._conn_seq: dict[tuple[str, str], int] = {}

    # ---- source-specific -------------------------------------------------
    @abstractmethod
    def url(self) -> str: ...

    def subscribe_messages(self) -> list[dict]:
        """Messages sent right after connecting (empty if subscription is in the URL)."""
        return []

    def subscription_error(self, msg: dict) -> str | None:
        """Return an error description if `msg` is a subscription/stream error, else None."""
        return None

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
    def process_raw(
        self, raw: str, conn_id: str, seq: int | None = None
    ) -> tuple[str, str | None, dict] | None:
        """Parse one frame and return `(topic, key, envelope)` for data frames, or None."""
        if self.is_control_text(raw):
            NON_DATA.labels(self.source).inc()
            return None

        try:
            msg: dict | str = json.loads(raw)
        except json.JSONDecodeError:
            msg = raw  # keep it: the normalizer will DLQ it with PARSE_ERROR

        if isinstance(msg, dict):
            sub_err = self.subscription_error(msg)
            if sub_err is not None:
                self.log.error(f"subscription error conn_id={conn_id}: {sub_err}")
                raise SubscriptionError(sub_err)
            if not self.is_data_message(msg):
                NON_DATA.labels(self.source).inc()
                return None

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

        if seq is None:
            seq_key = (conn_id, key or native or channel or "__default__")
            assigned_seq = self._conn_seq.get(seq_key, 0)
            self._conn_seq[seq_key] = assigned_seq + 1
        else:
            assigned_seq = seq

        envelope = make_envelope(
            source=self.source,
            channel=channel,
            native_symbol=native,
            payload=msg,
            collector_id=self.collector_id,
            conn_id=conn_id,
            seq=assigned_seq,
        )
        return self.topic, key, envelope

    def handle_raw(self, raw: str, conn_id: str, seq: int | None = None) -> bool:
        """Parse one frame, publish synchronously if it is data. Returns True if published."""
        result = self.process_raw(raw, conn_id, seq=seq)
        if result is None:
            return False
        topic_name, key, envelope = result
        self.sink(topic_name, key, envelope)
        MESSAGES.labels(self.source).inc()
        LAST_MESSAGE.labels(self.source).set(envelope["ingest_ts_us"] / 1e6)
        return True

    async def _sleep_backoff(
        self, backoff: float, loop: asyncio.AbstractEventLoop, deadline: float | None
    ) -> bool:
        """Sleep backoff + jitter; returns False if deadline is already reached."""
        sleep_s = backoff + random.uniform(0, backoff / 2)
        if deadline is not None:
            remaining = deadline - loop.time()
            if remaining <= 0:
                return False
            sleep_s = min(sleep_s, remaining)
        await asyncio.sleep(sleep_s)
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
                    self.log.info(f"connected conn_id={conn_id} symbols={len(self.native_symbols)}")
                    hb = asyncio.create_task(self.heartbeat(ws))
                    timeout = self.max_connection_seconds
                    if deadline is not None:
                        timeout = min(timeout, max(0.05, deadline - loop.time()))
                    closed_cleanly = False
                    data_count = 0
                    try:
                        data_count = await asyncio.wait_for(
                            self._consume(ws, conn_id), timeout=timeout
                        )
                        closed_cleanly = True
                    except asyncio.TimeoutError:
                        if deadline is not None and loop.time() >= deadline:
                            self.log.info(f"stopping after duration_seconds={duration_seconds}")
                            return
                        backoff = 1.0
                        RECONNECTS.labels(self.source, "rotation").inc()
                        self.log.info(f"rotating connection conn_id={conn_id}")
                    finally:
                        CONNECTED.labels(self.source).set(0)
                        hb.cancel()
                        with contextlib.suppress(asyncio.CancelledError):
                            await hb

                    if closed_cleanly:
                        if deadline is not None and loop.time() >= deadline:
                            return
                        if data_count > 0:
                            backoff = 1.0
                        RECONNECTS.labels(self.source, "closed").inc()
                        self.log.warning(
                            f"connection closed cleanly conn_id={conn_id} data_count={data_count}; "
                            f"retry in {backoff:.1f}s"
                        )
                        if not await self._sleep_backoff(backoff, loop, deadline):
                            return
                        backoff = min(backoff * 2, 60.0)
            except asyncio.CancelledError:
                CONNECTED.labels(self.source).set(0)
                raise
            except Exception as exc:  # noqa: BLE001 - any network or subscribe error → reconnect
                CONNECTED.labels(self.source).set(0)
                RECONNECTS.labels(self.source, type(exc).__name__).inc()
                self.log.warning(f"connection error {exc!r}; retry in {backoff:.1f}s")
                if not await self._sleep_backoff(backoff, loop, deadline):
                    return
                backoff = min(backoff * 2, 60.0)

    async def _consume(self, ws, conn_id: str) -> int:
        self._conn_seq.clear()
        data_count = 0
        async for raw in ws:
            raw_str = raw if isinstance(raw, str) else raw.decode("utf-8", "replace")
            result = self.process_raw(raw_str, conn_id, seq=None)
            if result is None:
                continue
            topic_name, key, envelope = result
            out = self.sink(topic_name, key, envelope)
            if inspect.isawaitable(out):
                await out
            MESSAGES.labels(self.source).inc()
            LAST_MESSAGE.labels(self.source).set(envelope["ingest_ts_us"] / 1e6)
            data_count += 1
        return data_count
