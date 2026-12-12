"""Bounded DET-08 simulation for a single decision, using in-memory wallet snapshots."""

from decimal import Decimal

from pyflink.common import Types
from pyflink.datastream.functions import KeyedProcessFunction
from pyflink.datastream.state import ListStateDescriptor, ValueStateDescriptor

from detector.metrics import US_PER_MILLISECOND
from detector.onchain import InflowChange, InflowWindow, attach_inflow, event_key, transition


class _TrackTransfers(KeyedProcessFunction):
    def __init__(self, wallets: dict, window: InflowWindow):
        self.wallets = wallets
        self.window = window

    def open(self, runtime_context):
        self.event = runtime_context.get_state(
            ValueStateDescriptor("inflow-event", Types.PICKLED_BYTE_ARRAY())
        )
        self.metrics = runtime_context.get_metrics_group()
        self.counters = {}

    def process_element(self, record, ctx):
        previous = self.event.value()
        current, change, status = transition(previous, record, self.wallets.get, self.window)
        if status not in self.counters:
            group = self.metrics.add_group("status", status)
            self.counters[status] = group.counter("cg_detector_inflow_transfers_total")
        self.counters[status].inc()
        if current != previous:
            self.event.update(current)
            ctx.timer_service().register_event_time_timer(
                self.window.decision_ts_us // US_PER_MILLISECOND
            )
        if change is not None:
            yield change

    def on_timer(self, timestamp, ctx):
        self.event.clear()
        return ()


def _exchange(record):
    return record.exchange if isinstance(record, InflowChange) else record.feature["exchange"]


class _JoinExchange(KeyedProcessFunction):
    def __init__(self, window: InflowWindow):
        self.window = window

    def open(self, runtime_context):
        self.total = runtime_context.get_state(
            ValueStateDescriptor("inflow-usd", Types.PICKLED_BYTE_ARRAY())
        )
        self.features = runtime_context.get_list_state(
            ListStateDescriptor("inflow-market-features", Types.PICKLED_BYTE_ARRAY())
        )

    def process_element(self, record, ctx):
        if isinstance(record, InflowChange):
            self.total.update((self.total.value() or Decimal(0)) + record.usd)
        else:
            self.features.add(record)
        ctx.timer_service().register_event_time_timer(
            self.window.decision_ts_us // US_PER_MILLISECOND
        )
        return ()

    def on_timer(self, timestamp, ctx):
        total = self.total.value() or Decimal(0)
        for scored in self.features.get() or ():
            yield attach_inflow(scored, total, self.window)
        self.features.clear()
        self.total.clear()


def simulate_inflow_stream(scored, transfers, wallets: dict, window: InflowWindow):
    """Join two bounded collections at their final watermark, regardless of input order."""
    if not window.active:
        return scored.map(lambda value: attach_inflow(value, Decimal(0), window))
    changes = transfers.key_by(event_key, key_type=Types.STRING()).process(
        _TrackTransfers(wallets, window)
    )
    return (
        scored.union(changes)
        .key_by(_exchange, key_type=Types.STRING())
        .process(_JoinExchange(window))
    )
