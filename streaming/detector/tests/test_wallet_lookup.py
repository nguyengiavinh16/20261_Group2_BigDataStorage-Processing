import json
from unittest.mock import Mock, call

import pytest

from cryptoguard_common.contracts import validate
from cryptoguard_common.paths import contracts_dir
from cryptoguard_common.timeutil import iso_to_us
from detector.wallet_lookup import lookup_wallets


def _sample(name):
    path = contracts_dir() / "samples" / f"{name}.valid.jsonl"
    record = json.loads(path.read_bytes().splitlines()[0])
    validate(record, f"{name}.v1")
    return record


TRANSFER = _sample("onchain_transfer")
WALLET = _sample("wallet_risk")
DECISION = WALLET["computed_at_ts_us"]
VENUE_KEY = f"exchange_wallet:{TRANSFER['to_address']}"
RISK_KEY = f"wallet_risk:{TRANSFER['from_address']}"


def _lookup(get, decision=DECISION):
    return lookup_wallets(
        TRANSFER, get, decision_ts_us=decision, min_risk=WALLET["risk_score"], max_age_days=1
    )


@pytest.mark.parametrize("use_bytes", [True, False])
def test_redis_keys_in_order_and_inclusive_cutoffs(use_bytes):
    store = {VENUE_KEY: "binance", RISK_KEY: json.dumps(WALLET)}
    if use_bytes:
        store = {key: value.encode() for key, value in store.items()}
    get = Mock(wraps=store.get)
    assert _lookup(get) == ("binance", "eligible")
    assert get.call_args_list == [call(VENUE_KEY), call(RISK_KEY)]


def test_snapshot_time_and_midnight_utc_boundaries():
    get = {VENUE_KEY: "okx", RISK_KEY: json.dumps(WALLET)}.get
    assert _lookup(get, DECISION - 1) == (None, "future_wallet")
    midnight = iso_to_us("2026-11-17T00:00:00Z")
    assert _lookup(get, midnight - 1) == ("okx", "eligible")
    assert _lookup(get, midnight) == (None, "stale_wallet")


@pytest.mark.parametrize("venue", [None, "", "ALL", "unlisted", b"\xff"])
def test_unknown_destination_skips_risk_lookup(venue):
    get = Mock(return_value=venue)
    assert _lookup(get) == (None, "unknown_exchange")
    get.assert_called_once_with(VENUE_KEY)


@pytest.mark.parametrize("responses", [[TimeoutError()], ["kraken", ConnectionError()]])
def test_redis_failure_on_either_key(responses):
    assert _lookup(Mock(side_effect=responses)) == (None, "redis_error")


def test_missing_wallet():
    assert _lookup({VENUE_KEY: "coinbase"}.get) == (None, "missing_wallet")


@pytest.mark.parametrize("payload", [b"\xff", "{", "{}", "null", "[]"])
def test_invalid_wallet_payload(payload):
    store = {VENUE_KEY: "coinbase", RISK_KEY: payload}
    assert _lookup(store.get) == (None, "invalid_wallet")


@pytest.mark.parametrize(
    ("changes", "reason"),
    [
        ({"address": TRANSFER["to_address"]}, "invalid_wallet"),
        ({"chain": "btc"}, "invalid_wallet"),
        ({"schema_version": "2.0"}, "invalid_wallet"),
        ({"risk_score": True}, "invalid_wallet"),
        ({"risk_score": float("nan")}, "invalid_wallet"),
        ({"taint_score": float("inf")}, "invalid_wallet"),
        ({"risk_score": 0.1}, "low_risk"),
        ({"as_of_date": "2026-11-31"}, "invalid_wallet"),
        ({"as_of_date": "2026-11-17"}, "future_wallet"),
        ({"as_of_date": "2026-11-14"}, "stale_wallet"),
        (
            {"as_of_date": "2026-11-16", "computed_at_ts_us": iso_to_us("2026-11-15T23:59:59Z")},
            "invalid_wallet",
        ),
        ({"computed_at_ts_us": iso_to_us("2026-11-14T23:59:59Z")}, "stale_wallet"),
        ({"last_seen_ts_us": DECISION + 1}, "future_wallet"),
    ],
)
def test_rejected_snapshots(changes, reason):
    store = {VENUE_KEY: "binance", RISK_KEY: json.dumps(WALLET | changes)}
    assert _lookup(store.get) == (None, reason)
