"""Engine wiring of sink.run() without Kafka or Mongo (team/05 §9, sink acceptance).

confluent_kafka and pymongo are replaced by small recorders for the duration of each test, so these
run in CI without a cluster. They check the guarantees the sink depends on:
  * offsets are committed only after the bulk write succeeded (crash => replay, never loss)
  * invalid messages are skipped and counted, never crash the loop, and still advance the offset
  * a failed write propagates and leaves the offset where it was
"""

import contextlib
import json
import sys
import types

import pytest

from cg_serving import sink
from cryptoguard_common.paths import contracts_dir

SAMPLES = contracts_dir() / "samples"


def _sample_alert() -> dict:
    return json.loads((SAMPLES / "alert.valid.jsonl").read_text().splitlines()[0])


class _Events:
    def __init__(self):
        self.log: list[str] = []
        self.fail_next_write = False


class _Msg:
    def __init__(self, topic: str, value, offset: int):
        self._topic, self._value, self._offset = topic, value, offset

    def topic(self):
        return self._topic

    def value(self):
        return self._value

    def offset(self):
        return self._offset

    def error(self):
        return None


def _fake_modules(events: _Events, batches: list[list[_Msg]], validate_rejects=False):
    """Install recorder modules; returns the mapping to restore afterwards."""

    class FakeCollection:
        def __init__(self, name):
            self.name = name

        def bulk_write(self, models, ordered=True):
            if events.fail_next_write:
                events.fail_next_write = False
                raise ConnectionError("mongo down")
            events.log.append(f"bulk:{self.name}:{len(models)}")

        def update_many(self, flt, payload):
            events.log.append(f"update_many:{self.name}")

    class FakeDB:
        def __getitem__(self, name):
            return FakeCollection(name)

    class FakeClient:
        def __init__(self, *a, **k):
            pass

        def __getitem__(self, name):
            return FakeDB()

    class FakeConsumer:
        def __init__(self, conf):
            self.conf = conf

        def subscribe(self, topics):
            events.log.append("subscribe:" + ",".join(topics))

        def consume(self, num_messages, timeout):
            return batches.pop(0) if batches else []

        def store_offsets(self, message):
            events.log.append("store_offset")

        def commit(self, asynchronous=False):
            events.log.append("commit")

        def close(self):
            events.log.append("close")

    class Op:  # driver op recorders (names match pymongo's classes)
        def __init__(self, *a, **k):
            self.args = a

    pymongo = types.ModuleType("pymongo")
    pymongo.MongoClient = FakeClient
    pymongo.ReplaceOne = Op
    pymongo.UpdateOne = Op
    pymongo.UpdateMany = Op
    kafka = types.ModuleType("confluent_kafka")
    kafka.Consumer = FakeConsumer

    def validate(record, schema):
        if validate_rejects and record.get("_reject"):
            raise ValueError(f"{schema}: rejected in test")

    contracts = types.ModuleType("cryptoguard_common.contracts")
    contracts.validate = validate

    fakes = {
        "pymongo": pymongo,
        "confluent_kafka": kafka,
        "cryptoguard_common.contracts": contracts,
    }
    saved = {name: sys.modules.get(name) for name in fakes}
    sys.modules.update(fakes)
    return saved


@contextlib.contextmanager
def _sink_env(batches, validate_rejects=False):
    events = _Events()
    saved = _fake_modules(events, batches, validate_rejects)
    try:
        yield events
    finally:
        for name, mod in saved.items():
            if mod is None:
                sys.modules.pop(name, None)
            else:
                sys.modules[name] = mod


def _total(batches) -> int:
    return sum(len(b) for b in batches)


def test_commit_happens_only_after_the_bulk_write():
    alert = json.dumps(_sample_alert()).encode()
    batches = [[_Msg("alerts.v1", alert, 0), _Msg("alerts.v1", alert, 1)]]
    with _sink_env(batches) as events:
        sink.run("live", batch=10, max_messages=_total(batches))
    write_index = events.log.index("bulk:alerts:2")
    commit_index = events.log.index("commit")
    assert write_index < commit_index, events.log
    assert write_index < events.log.index("store_offset") < commit_index
    assert events.log[-1] == "close"  # consumer closed in finally


def test_subscribes_only_to_the_topics_of_the_mode():
    with _sink_env([]) as events:
        sink.run("replay", batch=10, max_messages=0)
    assert events.log[0] == "subscribe:replay.alerts.v1,replay.features.symbol_1m.v1"
    with _sink_env([]) as events:
        sink.run("live", batch=10, max_messages=0)
    assert events.log[0] == "subscribe:alerts.v1,features.symbol_1m.v1"


def test_invalid_messages_are_skipped_and_offset_still_advances():
    good = json.dumps(_sample_alert()).encode()
    batches = [[_Msg("alerts.v1", b"{not json", 0), _Msg("alerts.v1", good, 1)]]
    with _sink_env(batches) as events:
        sink.run("live", batch=10, max_messages=_total(batches))
    assert "bulk:alerts:1" in events.log  # only the good message was written
    assert events.log.index("commit") > events.log.index("bulk:alerts:1")


def test_schema_rejects_are_counted_and_not_written():
    bad = dict(_sample_alert(), _reject=True)
    batches = [[_Msg("alerts.v1", json.dumps(bad).encode(), 0)]]
    with _sink_env(batches, validate_rejects=True) as events:
        sink.run("live", batch=10, max_messages=_total(batches))
    assert not any(entry.startswith("bulk:alerts") for entry in events.log)
    assert "commit" in events.log  # a rejected message is still consumed, not retried forever


def test_failed_write_propagates_and_does_not_commit():
    good = json.dumps(_sample_alert()).encode()
    batches = [[_Msg("alerts.v1", good, 0)]]
    with _sink_env(batches) as events:
        events.fail_next_write = True
        with pytest.raises(ConnectionError):
            sink.run("live", batch=10, max_messages=_total(batches))
    assert "commit" not in events.log  # the batch will be redelivered after restart
    assert "store_offset" not in events.log
