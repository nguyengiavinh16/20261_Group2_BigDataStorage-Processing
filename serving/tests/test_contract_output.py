"""Contract check (team/05 §9): documents returned by the API validate against alert.v1 once _id is
dropped. Path tested: contract sample -> sink mapping -> API shaping -> schema validation.

Needs jsonschema (libs/common dependency). Skipped when it is missing.
"""

import json

import pytest

from cg_serving.queries import to_api
from cg_serving.sink_logic import alert_doc, process_message
from cryptoguard_common.paths import contracts_dir


def _sample_alerts() -> list[dict]:
    lines = (contracts_dir() / "samples" / "alert.valid.jsonl").read_text().splitlines()
    return [json.loads(x) for x in lines if x.strip()]


def test_sink_then_api_output_validates_against_alert_v1():
    contracts = pytest.importorskip("cryptoguard_common.contracts")
    for alert in _sample_alerts():
        ops = process_message(
            "alerts.v1", json.dumps(alert), mode="live", validate=contracts.validate
        )
        stored = alert_doc(alert)  # what Mongo holds, with _id
        op = next(o for o in ops if o.collection == "alerts")
        assert stored["_id"] == op.payload["_id"]
        api_doc = to_api(op.payload)  # what GET /alerts returns
        assert "_id" not in api_doc
        contracts.validate(api_doc, "alert.v1")


def test_api_shape_equals_contract_fields_only():
    alert = _sample_alerts()[0]
    api_doc = to_api(alert_doc(alert))
    assert api_doc == alert  # the stored document only adds _id


def test_wallet_sample_validates_after_api_shaping():
    contracts = pytest.importorskip("cryptoguard_common.contracts")
    lines = (contracts_dir() / "samples" / "wallet_risk.valid.jsonl").read_text().splitlines()
    doc = json.loads(lines[0])
    stored = {"_id": doc["address"], **doc}  # what R4's export writes
    api_doc = to_api(stored)
    assert "_id" not in api_doc
    contracts.validate(api_doc, "wallet_risk.v1")
