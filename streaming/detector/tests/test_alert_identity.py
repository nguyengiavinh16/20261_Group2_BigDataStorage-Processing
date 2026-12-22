"""DET-06/07. A lost acknowledgement must never suppress the retry."""

import json
from uuid import uuid4

import pytest

from cryptoguard_common.contracts import validate
from detector.alert_identity import identity_key, retain_alert
from detector.inflow_simulation import sample


def test_first_delivery_is_replayed_with_identical_payload_until_expiry():
    state = {}

    def store(key, payload, *, nx, get, ex):
        assert nx and get and ex == 120
        old = state.get(key)
        state.setdefault(key, payload.encode())
        return old

    alert = sample("alert") | {"alert_id": str(uuid4())}
    retry = alert | {
        "alert_id": str(uuid4()),
        "detected_at_ts_us": alert["detected_at_ts_us"] + 10,
    }
    assert retain_alert(alert, store, 120) == (alert, "new")
    recovered, status = retain_alert(retry, store, 120)
    validate(recovered, "alert.v1")
    assert recovered == alert and status == "reused"
    state.clear()
    assert retain_alert(retry, store, 120) == (retry, "new")
    validate(retry, "alert.v1")


def test_isolated_keys_for_replays_and_distinct_decisions():
    live = sample("alert") | {"replay_run_id": None}
    for key in (
        "replay_run_id",
        "alert_type",
        "window_start_ts_us",
        "window_end_ts_us",
        "case_id",
        "rule_version",
        "model_version",
        "exchange",
        "symbol",
    ):
        assert identity_key(live) != identity_key(live | {key: "changed"})
    assert identity_key(live | {"replay_run_id": "a:b"}) != identity_key(
        live | {"replay_run_id": "a"}
    )


@pytest.mark.parametrize("problem", ["timeout", "json", "schema", "run", "uuid", "nan"])
def test_fail_open_preserves_alert_and_reports_degradation(problem):
    alert = sample("alert") | {"alert_id": str(uuid4())}

    def store(*args, **kwargs):
        if problem == "timeout":
            raise TimeoutError()
        return {
            "json": b"invalid",
            "schema": b"{}",
            "nan": json.dumps(alert | {"risk_score": float("nan")}),
            "run": json.dumps(alert | {"replay_run_id": "other-run"}),
            "uuid": json.dumps(alert | {"alert_id": "00000000-0000-0000-0000-000000000000"}),
        }[problem]

    result, status = retain_alert(alert, store, 120)
    validate(result, "alert.v1")
    assert result == alert and status == "error"
