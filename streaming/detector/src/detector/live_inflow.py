"""DET-08 live enrichment. Market decisions never wait for ETH confirmations.

The ETH branch checks wallet risk at confirmation arrival. The exchange branch
freezes the deltas already received when each market feature arrives, including
any retractions. Later corrections affect subsequent decisions only. This is
processing-time enrichment, not a historical reconstruction. Redis failures
and late confirmations may undercount. A feature delayed by more than one
lookback gets no signal, so two lookbacks of state cover every eligible minute.
"""

import json
from dataclasses import dataclass, replace
from decimal import Decimal

from cryptoguard_common.timeutil import US_PER_SECOND, floor_to_window, now_us
from detector.baseline import ScoredFeature
from detector.metrics import US_PER_MILLISECOND
from detector.onchain import (
    InflowSettings,
    InflowWindow,
    TransferState,
    attach_inflow,
    event_key,
    transition,
)

MINUTE_US = 60 * US_PER_SECOND


@dataclass(frozen=True)
class TrackedTransfer:
    state: TransferState
    minute: int


@dataclass(frozen=True)
class Delta:
    exchange: str
    minute: int
    usd: Decimal


def decode_transfer(row):
    """Route malformed input through one rejection key, without retaining it."""
    try:
        tx = json.loads(row.record_value.decode("utf-8"))
        if (
            not isinstance(tx, dict)
            or type(tx.get("block_ts_us")) is not int
            or type(tx.get("ingest_ts_us")) is not int
            or tx.get("replay_run_id") is not None
        ):
            return b"", {}
        # Reject Python's permissive NaN/Infinity, overflow and lone surrogates
        # before a malformed retraction can reach keyed state.
        json.dumps(tx, allow_nan=False, ensure_ascii=False).encode("utf-8")
        return row.record_key, tx
    except (AttributeError, ValueError, RecursionError):
        return b"", {}


def update_transfer(previous, record, get, settings: InflowSettings, clock_us: int):
    # Admission retains an extra lookback for market lateness. The actual signal
    # always uses the original configured interval in snapshot() below.
    admission = replace(settings, window_minutes=2 * settings.window_minutes)
    state, change, status = transition(
        previous.state if previous else None,
        record,
        get,
        InflowWindow(admission, clock_us, clock_us),
    )
    if state is None or (previous and previous.state == state):
        return previous, None, status
    # A reorg can supply a different timestamp or amount. Undo the original entry.
    minute = previous.minute if previous else floor_to_window(record[1]["block_ts_us"], 60)
    delta = Delta(change.exchange, minute, change.usd) if change else None
    return TrackedTransfer(state, minute), delta, status


def snapshot(scored: ScoredFeature, get, settings: InflowSettings, clock_us: int):
    """Only complete UTC minutes strictly before this feature's end contribute."""
    feature = scored.feature
    end = feature["window_end_ts_us"]
    if (
        not settings.enabled
        or feature.get("replay_run_id") is not None
        or feature["exchange"] == "ALL"
        or feature["computed_at_ts_us"] > clock_us
        or end % MINUTE_US
        or not 0 <= clock_us - end < settings.window_minutes * MINUTE_US
    ):
        return scored if scored.inflow is None else replace(scored, inflow=None)
    window = InflowWindow(settings, end, clock_us)
    total = sum(
        (get(ts) or Decimal(0) for ts in range(window.start_ts_us, end, MINUTE_US)), Decimal(0)
    )
    return attach_inflow(scored, total, window)


def _exchange(value):
    return value.exchange if isinstance(value, Delta) else value.feature["exchange"]


def attach_live_inflow(
    scored, transfers, settings: InflowSettings, redis_url: str, timeout: float, idle_seconds: int
):
    """Wire one live-only branch into the existing job, after the market windows."""
    if not settings.enabled:
        return scored

    from pyflink.common import Duration, Time, Types
    from pyflink.common.watermark_strategy import TimestampAssigner, WatermarkStrategy
    from pyflink.datastream.functions import KeyedProcessFunction
    from pyflink.datastream.state import MapStateDescriptor, StateTtlConfig, ValueStateDescriptor
    from redis import Redis
    from redis.backoff import NoBackoff
    from redis.retry import Retry

    def bounded(descriptor):
        ttl = (
            StateTtlConfig.new_builder(Time.seconds(2 * settings.window_minutes * 60))
            .set_update_type(StateTtlConfig.UpdateType.OnCreateAndWrite)
            .set_state_visibility(StateTtlConfig.StateVisibility.NeverReturnExpired)
            .build()
        )
        descriptor.enable_time_to_live(ttl)
        return descriptor

    class Track(KeyedProcessFunction):
        def open(self, runtime_context):
            self.client = Redis.from_url(
                redis_url,
                socket_timeout=timeout,
                socket_connect_timeout=timeout,
                retry=Retry(NoBackoff(), 0),
            )
            self.events = runtime_context.get_state(
                bounded(ValueStateDescriptor("live-inflow-event", Types.PICKLED_BYTE_ARRAY()))
            )
            self.metrics = runtime_context.get_metrics_group()
            self.counters = {}

        def close(self):
            self.client.close()

        def process_element(self, record, ctx):
            previous = self.events.value()
            state, delta, status = update_transfer(
                previous, record, self.client.get, settings, now_us()
            )
            if status not in self.counters:
                self.counters[status] = self.metrics.add_group("status", status).counter(
                    "cg_detector_inflow_transfers_total"
                )
            self.counters[status].inc()
            if state != previous:
                self.events.update(state)
            if delta:
                yield delta

    class Arrival(TimestampAssigner):
        def extract_timestamp(self, value, record_timestamp):
            return now_us() // US_PER_MILLISECOND

    class Join(KeyedProcessFunction):
        def open(self, runtime_context):
            self.minutes = runtime_context.get_map_state(
                bounded(
                    MapStateDescriptor("live-inflow-usd", Types.LONG(), Types.PICKLED_BYTE_ARRAY())
                )
            )

        def process_element(self, value, ctx):
            if isinstance(value, Delta):
                total = (self.minutes.get(value.minute) or Decimal(0)) + value.usd
                self.minutes.put(value.minute, total)
            else:
                yield snapshot(value, self.minutes.get, settings, now_us())

    # Block time can lag by many confirmations. Keep it in the delta, not in
    # the watermark feeding case cleanup. Idle ETH partitions must drop out.
    strategy = (
        WatermarkStrategy.for_monotonous_timestamps()
        .with_idleness(Duration.of_seconds(idle_seconds))
        .with_timestamp_assigner(Arrival())
    )
    changes = (
        transfers.map(decode_transfer)
        .key_by(event_key, key_type=Types.STRING())
        .process(Track())
        .name("Track confirmed ETH transfers")
        .assign_timestamps_and_watermarks(strategy)
    )
    return (
        scored.union(changes)
        .key_by(_exchange, key_type=Types.STRING())
        .process(Join())
        .name("Snapshot risky inflows by exchange")
    )
