import json
from datetime import datetime, timezone

import pytest

from cg_serving.sink_logic import (
    InvalidMessage,
    alert_doc,
    case_pipeline,
    close_stale_op,
    feature_key,
    process_message,
)
from cryptoguard_common.paths import contracts_dir

MIN = 60_000_000


def _sample(stem: str) -> dict:
    line = (contracts_dir() / "samples" / f"{stem}.valid.jsonl").read_text().splitlines()[0]
    return json.loads(line)


def _no_validation(record, schema):  # the real validator is exercised in contracts tests
    return None


def _live_alert() -> dict:
    return _sample("alert")


def test_alert_doc_uses_alert_id_as_mongo_id():
    alert = _live_alert()
    doc = alert_doc(alert)
    assert doc["_id"] == alert["alert_id"]
    assert doc["alert_id"] == alert["alert_id"]  # contract field kept


def test_live_alert_produces_alert_replace_and_case_upsert():
    alert = _live_alert()
    ops = process_message(
        "alerts.v1", json.dumps(alert), mode="live", validate=_no_validation
    )
    assert [o.collection for o in ops] == ["alerts", "cases"]
    assert ops[0].kind == "replace" and ops[0].filter == {"_id": alert["alert_id"]}
    assert ops[1].kind == "pipeline_update" and ops[1].filter == {"_id": alert["case_id"]}


def test_case_pipeline_is_idempotent_by_design():
    """alert_count is a set size, not $inc, so the same alert twice keeps the count."""
    stages = case_pipeline(_live_alert())
    text = json.dumps(stages)
    assert "$setUnion" in text and "$size" in text and "$inc" not in text
    assert stages[1] == {"$set": {"alert_count": {"$size": "$alert_ids"}}}


def test_case_pipeline_reopens_a_case_closed_by_the_stale_closer():
    """A new alert on a closed case must reopen it (late/backlogged alerts are real)."""
    fields = case_pipeline(_live_alert())[0]["$set"]
    assert fields["status"] == "open"


def test_case_pipeline_uses_event_time_bounds():
    alert = _live_alert()
    fields = case_pipeline(alert)[0]["$set"]
    assert fields["first_alert_ts_us"]["$min"][1] == alert["window_start_ts_us"]
    assert fields["last_alert_ts_us"]["$max"][1] == alert["window_end_ts_us"]


def test_replay_alert_goes_only_to_alerts_replay():
    alert = dict(_live_alert(), replay_run_id="run-1")
    ops = process_message(
        "replay.alerts.v1", json.dumps(alert), mode="replay", validate=_no_validation
    )
    assert [o.collection for o in ops] == ["alerts_replay"]


def test_replay_alert_on_live_topic_is_rejected():
    alert = dict(_live_alert(), replay_run_id="run-1")
    with pytest.raises(InvalidMessage) as exc:
        process_message("alerts.v1", json.dumps(alert), mode="live", validate=_no_validation)
    assert exc.value.reason == "replay_in_live"


def test_live_alert_in_replay_mode_is_rejected():
    with pytest.raises(InvalidMessage) as exc:
        process_message(
            "replay.alerts.v1", json.dumps(_live_alert()), mode="replay", validate=_no_validation
        )
    assert exc.value.reason == "live_in_replay"


def test_replay_mode_ignores_live_and_feature_topics():
    with pytest.raises(InvalidMessage) as exc:
        process_message("alerts.v1", "{}", mode="replay", validate=_no_validation)
    assert exc.value.reason == "unexpected_topic"


def test_bad_json_and_non_object_are_invalid():
    with pytest.raises(InvalidMessage) as exc:
        process_message("alerts.v1", "{not json", mode="live", validate=_no_validation)
    assert exc.value.reason == "bad_json"
    with pytest.raises(InvalidMessage) as exc:
        process_message("alerts.v1", "[1,2]", mode="live", validate=_no_validation)
    assert exc.value.reason == "not_an_object"


def test_schema_failure_is_counted_not_raised_as_crash():
    def reject(record, schema):
        raise ValueError(f"{schema}: bad field")

    with pytest.raises(InvalidMessage) as exc:
        process_message("alerts.v1", json.dumps(_live_alert()), mode="live", validate=reject)
    assert exc.value.reason == "schema"


def test_features_become_keyed_documents_with_real_datetime_for_ttl():
    feat = _sample("symbol_features_1m")
    ops = process_message(
        "features.symbol_1m.v1", json.dumps(feat), mode="live", validate=_no_validation
    )
    (op,) = ops
    assert op.collection == "symbol_features_recent"
    assert op.payload["_id"] == feature_key(feat)
    assert op.payload["computed_at"] == datetime.fromtimestamp(
        feat["computed_at_ts_us"] / 1_000_000, tz=timezone.utc
    )
    assert op.payload["computed_at"].tzinfo is not None


def test_same_message_twice_gives_identical_operations():
    raw = json.dumps(_live_alert())
    first = process_message("alerts.v1", raw, mode="live", validate=_no_validation)
    second = process_message("alerts.v1", raw, mode="live", validate=_no_validation)
    assert first == second


def test_close_stale_cases_cutoff_uses_gap_minutes():
    now = 1_794_900_000_000_000
    op = close_stale_op(now, 30)
    assert op.collection == "cases" and op.kind == "update_many"
    assert op.filter == {"status": "open", "last_alert_ts_us": {"$lt": now - 30 * MIN}}
    assert op.payload == {"$set": {"status": "closed"}}
