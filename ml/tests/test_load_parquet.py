"""load_parquet: R4 parquet rows → contract-valid Mongo documents. Small inline frames, no big files."""

import json
from datetime import datetime, timezone

import pytest

pd = pytest.importorskip("pandas")
np = pytest.importorskip("numpy")

from cg_serving.load_parquet import feature_docs, wallet_docs, write  # noqa: E402
from cg_serving.sink_logic import feature_key  # noqa: E402
from cryptoguard_common.contracts import ContractError  # noqa: E402
from cryptoguard_common.paths import contracts_dir  # noqa: E402

NOW = datetime(2026, 12, 15, 8, 0, tzinfo=timezone.utc)


def _sample(stem: str) -> dict:
    return json.loads(
        (contracts_dir() / "samples" / f"{stem}.valid.jsonl").read_text().splitlines()[0]
    )


def wallet_frame(*risks: float) -> "pd.DataFrame":
    base = _sample("wallet_risk")
    base.pop("schema_version")
    rows = []
    for i, risk in enumerate(risks):
        # what pandas gives back from parquet: numpy arrays, NaN, float timestamps
        rows.append(
            base
            | {
                "address": "0x" + str(i) * 40,
                "risk_score": risk,
                "label_sources": np.array(["darklist"], dtype=object),
                "first_seen_ts_us": float("nan"),
                "last_seen_ts_us": 1.795e15,
                "nearest_bad_address": None,
                "as_of_date": datetime(2026, 11, 20).date(),
            }
        )
    return pd.DataFrame(rows)


def feature_frame() -> "pd.DataFrame":
    base = _sample("symbol_features_1m")
    base.pop("schema_version", None)
    base.pop("replay_run_id", None)
    rows = [base | {"volume_z": float("nan"), "window_start": pd.Timestamp("2026-12-07", tz="UTC")}]
    return pd.DataFrame(rows)


def test_wallets_below_min_risk_are_skipped_and_values_are_plain_python():
    docs = list(wallet_docs(wallet_frame(0.0, 0.6), min_risk=0.01))
    assert [d["risk_score"] for d in docs] == [0.6]
    d = docs[0]
    assert d["_id"] == d["address"] and d["schema_version"] == "1.0"
    assert d["label_sources"] == ["darklist"]  # numpy array → list, not the bare string
    assert d["first_seen_ts_us"] is None and d["last_seen_ts_us"] == 1795000000000000
    assert d["as_of_date"] == "2026-11-20"


def test_invalid_wallet_row_stops_the_load():
    with pytest.raises(ContractError):
        list(wallet_docs(wallet_frame(7.0), min_risk=0.0))


def test_feature_docs_use_sink_key_null_for_nan_and_load_time_for_ttl():
    (doc,) = list(feature_docs(feature_frame(), NOW))
    assert doc["_id"] == feature_key(doc)
    assert doc["volume_z"] is None and "window_start" not in doc
    assert doc["computed_at"] == NOW  # not the old export time: the 7-day TTL would delete it
    assert doc["schema_version"] == "1.0" and doc["replay_run_id"] is None


class Collection:
    def __init__(self):
        self.docs: dict = {}

    def bulk_write(self, ops, ordered=False):
        for op in ops:  # pymongo ReplaceOne keeps its arguments in _filter/_doc
            self.docs[op._filter["_id"]] = op._doc


def test_write_is_idempotent_and_batches(monkeypatch):
    import cg_serving.load_parquet as lp

    monkeypatch.setattr(lp, "BATCH", 2)
    col = Collection()
    docs = list(wallet_docs(wallet_frame(0.6, 0.7, 0.8), min_risk=0.0))
    assert write(col, docs) == 3 and write(col, docs) == 3
    assert len(col.docs) == 3


def test_gold_provenance_stays_out_of_v1_message():
    (doc,) = list(feature_docs(feature_frame().assign(source="live"), NOW))
    assert "source" not in doc
