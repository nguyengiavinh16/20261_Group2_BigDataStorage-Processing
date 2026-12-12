import gzip
import json
import sys
from pathlib import Path

import pytest

from cg_batch.exports import (
    export_baselines_to_redis,
    export_exchange_wallets_to_redis,
    export_wallet_risk_to_mongo,
    export_wallet_risk_to_redis,
    load_exchange_wallets,
    redis_baseline_key,
    redis_exchange_wallet_key,
    redis_wallet_risk_key,
)
from cg_batch.graph.taint import hops_from_seeds, propagate_taint
from cg_batch.jobs.data_quality import aggregate_data_quality_daily, parse_archived_dlq
from cg_batch.jobs.gold_alerts_history import parse_archived_alerts
from cg_batch.jobs.gold_pump_cases import build_pump_cases
from cg_batch.jobs.gold_symbol_features import (
    compute_symbol_baselines,
    compute_symbol_features_1m,
)
from cg_batch.jobs.wallet_graph import aggregate_wallet_edges, compute_wallet_risk
from cryptoguard_common.contracts import validate
from cryptoguard_common.timeutil import US_PER_SECOND, iso_to_us
from detector.baseline import BaselineSettings, RedisBaselineReader
from detector.wallet_lookup import lookup_wallets


class _FakeRedis:
    def __init__(self) -> None:
        self.kv: dict[str, tuple[str, int | None]] = {}

    def set(self, key: str, value: str, ex: int | None = None) -> bool:
        self.kv[key] = (value, ex)
        return True

    def get(self, key: str) -> str | None:
        item = self.kv.get(key)
        return item[0] if item else None


class _FakeCollection:
    def __init__(self) -> None:
        self.docs: dict[str, dict] = {}

    def replace_one(self, query: dict, doc: dict, upsert: bool = False) -> None:
        if upsert or query["_id"] in self.docs:
            self.docs[query["_id"]] = dict(doc)


def test_gold_symbol_features_baselines_and_redis_roundtrip():
    base_ts = iso_to_us("2026-11-16T07:00:00Z")
    trades = [
        {
            "event_id": "binance:PEPEUSDT:1",
            "exchange": "binance",
            "symbol": "PEPE-USDT",
            "trade_id": "1",
            "price": 0.00002,
            "qty": 5_000_000.0,
            "quote_qty": 100.0,
            "quote_qty_usd": 100.0,
            "taker_side": "buy",
            "event_ts_us": base_ts + 5 * US_PER_SECOND,
        },
        {
            "event_id": "okx:PEPE-USDT:2",
            "exchange": "okx",
            "symbol": "PEPE-USDT",
            "trade_id": "2",
            "price": 0.000021,
            "qty": 5_000_000.0,
            "quote_qty": 105.0,
            "quote_qty_usd": 105.0,
            "taker_side": "sell",
            "event_ts_us": base_ts + 10 * US_PER_SECOND,
        },
        {
            "event_id": "binance:PEPEUSDT:3",
            "exchange": "binance",
            "symbol": "PEPE-USDT",
            "trade_id": "3",
            "price": 0.000022,
            "qty": 10_000_000.0,
            "quote_qty": 220.0,
            "quote_qty_usd": 220.0,
            "taker_side": "buy",
            "event_ts_us": base_ts + 65 * US_PER_SECOND,
        },
    ]

    feats = compute_symbol_features_1m(trades, computed_at_ts_us=base_ts + 130 * US_PER_SECOND)
    # Two 1-minute windows: (07:00 binance, okx, ALL) and (07:01 binance, ALL)
    assert len(feats) == 5
    for f in feats:
        validate(f, "symbol_features_1m.v1")

    baselines = compute_symbol_baselines(feats, as_of_date="2026-11-16", baseline_days=7)
    b_binance = next(b for b in baselines if b["exchange"] == "binance")
    assert b_binance["hour_of_day"] == 7
    assert b_binance["n_windows"] == 2
    assert b_binance["mean_volume_usd"] == pytest.approx(160.0)
    assert b_binance["std_volume_usd"] == pytest.approx(60.0)

    redis = _FakeRedis()
    assert export_baselines_to_redis(baselines, redis) == len(baselines)
    key = redis_baseline_key("PEPE-USDT", "binance", 7)
    assert key in redis.kv and redis.kv[key][1] == 3 * 24 * 3600

    # Verify R3 RedisBaselineReader reads it back cleanly on the following day
    reader = RedisBaselineReader(redis.get, BaselineSettings(min_windows=2), redis_errors=())
    lookup = reader.lookup(
        {
            "symbol": "PEPE-USDT",
            "exchange": "binance",
            "window_start_ts_us": iso_to_us("2026-11-17T07:00:00Z"),
        }
    )
    assert lookup.status == "hit"
    assert lookup.snapshot is not None
    assert lookup.snapshot.mean == pytest.approx(160.0)

    # Re-score with baseline present
    scored_feats = compute_symbol_features_1m(
        trades,
        computed_at_ts_us=base_ts + 130 * US_PER_SECOND,
        baselines={(b["symbol"], b["exchange"], b["hour_of_day"]): b for b in baselines},
    )
    w2_bin = next(
        f
        for f in scored_feats
        if f["exchange"] == "binance" and f["window_start_ts_us"] == base_ts + 60 * US_PER_SECOND
    )
    assert w2_bin["baseline_volume_usd"] == pytest.approx(160.0)
    assert w2_bin["volume_z"] == pytest.approx(1.0)


def test_wallet_graph_matches_taint_spec_and_exports_for_detector():
    bad = "0xbad0000000000000000000000000000000000001"
    clean = "0x1111111111111111111111111111111111111111"
    hop1 = "0x2222222222222222222222222222222222222222"
    exch = "0x28c6c06298d514db089934071355e5743bf21d60"  # binance in exchange_wallets.csv
    innocent = "0x3333333333333333333333333333333333333333"
    ts_us = iso_to_us("2026-11-16T06:00:00Z")

    transfers = [
        {"from_address": bad, "to_address": hop1, "token_symbol": "USDT", "amount_usd": 100.0, "block_ts_us": ts_us, "status": "confirmed"},
        {"from_address": clean, "to_address": hop1, "token_symbol": "USDT", "amount_usd": 100.0, "block_ts_us": ts_us, "status": "confirmed"},
        {"from_address": hop1, "to_address": exch, "token_symbol": "USDT", "amount_usd": 50.0, "block_ts_us": ts_us + 1_000_000, "status": "confirmed"},
        {"from_address": exch, "to_address": innocent, "token_symbol": "USDT", "amount_usd": 50.0, "block_ts_us": ts_us + 2_000_000, "status": "confirmed"},
        # Retracted transfer must be ignored
        {"from_address": bad, "to_address": innocent, "token_symbol": "USDT", "amount_usd": 999.0, "block_ts_us": ts_us + 3_000_000, "status": "retracted"},
    ]
    edges = aggregate_wallet_edges(transfers, as_of_date="2026-11-16")
    assert len(edges) == 4

    labels = [
        {
            "entity_type": "wallet",
            "entity_id": bad,
            "label": "sanctioned",
            "source": "ofac",
            "confidence": 1.0,
            "valid_from_ts_us": iso_to_us("2026-11-15T00:00:00Z"),
            "valid_to_ts_us": None,
        }
    ]
    ex_map = load_exchange_wallets("eth")
    ex_set = frozenset(ex_map.keys())
    computed_at = iso_to_us("2026-11-16T23:59:59Z")

    risk_rows = compute_wallet_risk(
        edges,
        labels,
        as_of_date="2026-11-16",
        computed_at_ts_us=computed_at,
        exchange_wallets_set=ex_set,
    )
    by_addr = {r["address"]: r for r in risk_rows}

    ref_edges = [(e["src"], e["dst"], e["total_usd"]) for e in edges]
    ref_taint = propagate_taint(ref_edges, {bad}, exchange_wallets=ex_set)
    ref_hops = hops_from_seeds(ref_edges, {bad}, exchange_wallets=ex_set)

    assert by_addr[bad]["risk_score"] == 1.0
    assert by_addr[hop1]["taint_score"] == pytest.approx(ref_taint[hop1])
    assert by_addr[hop1]["hops_to_nearest_bad"] == ref_hops[hop1] == 1
    assert by_addr[hop1]["nearest_bad_address"] == bad
    assert by_addr[hop1]["nearest_bad_source"] == "ofac"
    assert by_addr[exch]["is_exchange_wallet"] is True
    assert by_addr[exch]["risk_score"] <= 0.3
    assert by_addr[innocent]["taint_score"] == 0.0
    assert by_addr[innocent]["hops_to_nearest_bad"] is None

    # Export to Redis & MongoDB and verify R3 lookup_wallets compatibility
    redis = _FakeRedis()
    coll = _FakeCollection()
    assert export_exchange_wallets_to_redis(ex_map, redis) == len(ex_map)
    exported_risk = export_wallet_risk_to_redis(risk_rows, redis)
    assert exported_risk == 3  # bad (1.0), hop1 (0.25), exch (0.125) >= 0.1
    assert redis_wallet_risk_key(innocent) not in redis.kv
    assert redis_exchange_wallet_key(exch) in redis.kv
    assert export_wallet_risk_to_mongo(risk_rows, coll) == len(risk_rows)

    ex_detected, status = lookup_wallets(
        {"chain": "eth", "from_address": hop1, "to_address": exch},
        redis.get,
        decision_ts_us=computed_at,
        max_age_days=3,
        min_risk=0.2,
    )
    assert ex_detected == "binance" and status == "eligible"


def test_gold_pump_cases_alerts_history_and_data_quality():
    ts_us = iso_to_us("2026-11-16T07:05:00Z")
    labels = [
        {
            "label_id": "lbl-1",
            "entity_type": "pump_event",
            "entity_id": "PEPE-USDT:binance:1794812700000000",
            "label": "pump",
            "source": "pump_dataset",
            "valid_from_ts_us": ts_us,
            "metadata_json": json.dumps({"pump_id": "p-1", "group": "tg"}),
        },
        {
            "label_id": "lbl-2",
            "entity_type": "pump_event",
            "entity_id": "MISSING-USDT:binance:1794812700000000",
            "label": "pump",
            "source": "pump_dataset",
            "valid_from_ts_us": ts_us,
            "metadata": {"pump_id": "p-2", "group": "tg"},
        },
    ]
    pumps = build_pump_cases(labels, {"PEPE-USDT": {"2026-11-16"}})
    assert len(pumps) == 2
    assert pumps[0]["pump_id"] == "p-1" and pumps[0]["has_trade_data"] is True
    assert pumps[1]["pump_id"] == "p-2" and pumps[1]["has_trade_data"] is False

    alert = {
        "schema_version": "1.0",
        "alert_id": "11111111-1111-4111-8111-111111111111",
        "case_id": "PEPE-USDT:binance:1794812700000000",
        "alert_type": "PUMP_SUSPECTED",
        "symbol": "PEPE-USDT",
        "exchange": "binance",
        "window_start_ts_us": ts_us,
        "window_end_ts_us": ts_us + 60_000_000,
        "detected_at_ts_us": ts_us + 61_000_000,
        "risk_score": 0.92,
        "severity": "critical",
        "reasons": [{"code": "VOLUME_Z_HIGH", "value": 8.0, "threshold": 5.0}],
        "rule_version": "pump-v1",
        "model_version": None,
        "replay_run_id": None,
    }
    validate(alert, "alert.v1")
    gz_alerts = gzip.compress((json.dumps(alert) + "\n{bad\n").encode("utf-8"))
    hist_rows, rej = parse_archived_alerts(gz_alerts)
    assert len(hist_rows) == 1 and rej == 1
    assert hist_rows[0]["alert_id"] == alert["alert_id"]

    dlq_item = {
        "schema_version": "1.0",
        "error_type": "UNKNOWN_SYMBOL",
        "error_message": "not found",
        "source_topic": "raw.trades.binance.v1",
        "source_partition": 0,
        "source_offset": 4,
        "source_key": "FOO",
        "raw_value": "{}",
        "detected_at_ts_us": ts_us,
        "detected_by": "normalizer",
    }
    validate(dlq_item, "dlq_record.v1")
    dlq_parsed = parse_archived_dlq(gzip.compress((json.dumps(dlq_item) + "\n").encode("utf-8")))
    assert len(dlq_parsed) == 1

    dq_rows = aggregate_data_quality_daily(
        "2026-11-16",
        dlq_records=dlq_parsed,
        trade_records=[
            {"exchange": "binance", "event_ts_us": ts_us, "ingest_ts_us": ts_us + 25_000},
            {"exchange": "binance", "event_ts_us": ts_us, "ingest_ts_us": ts_us + 100_000},
        ],
        onchain_records=[
            {"block_ts_us": ts_us, "ingest_ts_us": ts_us + 500_000},
        ],
        computed_at_ts_us=ts_us + 1_000_000,
    )
    by_src = {r["source"]: r for r in dq_rows}
    assert by_src["binance"]["records_valid"] == 2
    assert by_src["binance"]["unknown_symbols"] == 1
    assert by_src["binance"]["dlq_count"] == 1
    assert by_src["binance"]["p95_ingest_lag_ms"] == 100.0
    assert by_src["eth"]["records_valid"] == 1
    assert by_src["eth"]["p95_ingest_lag_ms"] == 500.0


def test_airflow_gold_dag_and_spark_dry_run(monkeypatch):
    dags_dir = str(Path(__file__).resolve().parents[1] / "airflow" / "dags")
    if dags_dir not in sys.path:
        sys.path.insert(0, dags_dir)
    import _spark_app  # noqa: E402
    import gold_daily_pipeline  # noqa: E402

    monkeypatch.setenv("CG_AIRFLOW_DRY_RUN", "1")
    specs = gold_daily_pipeline.build_gold_specs("2026-11-16")
    assert set(specs) == {
        "symbol_features",
        "pump_cases",
        "wallet_graph",
        "alerts_history",
        "data_quality",
    }
    res = _spark_app.submit_spark_application(specs["wallet_graph"])
    assert res["submitted"] is False
    assert res["mode"] == "dry_run"
    assert res["name"] == "cg-gold-wallet-graph-2026-11-16"
