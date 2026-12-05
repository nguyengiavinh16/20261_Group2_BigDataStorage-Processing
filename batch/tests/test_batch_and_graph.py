import ast
import hashlib
import io
import zipfile
from pathlib import Path

import pytest

from cg_batch.graph.taint import (
    Edge,
    compute_wallet_risk,
    extract_wallet_subgraph,
    format_redis_wallet_risk_hash,
)
from cg_batch.ingest.binance_vision import parse_binance_trades_zip, verify_sha256
from cg_batch.ingest.darklist import parse_darklist_json
from cg_batch.ingest.gdelt import filter_gdelt_gkg_rows
from cg_batch.ingest.ofac import parse_ofac_addresses
from cg_batch.ingest.pump_dataset import parse_pump_csv
from cg_batch.jobs.bronze_to_silver_trades import parse_kafka_canonical_jsonl
from cg_batch.jobs.dq_daily import compute_dq_metrics
from cg_batch.jobs.elliptic_validate import evaluate_taint_on_graph, generate_demo_aml_graph
from cg_batch.jobs.gold_pump_cases import match_cases_to_pump_events
from cg_batch.jobs.gold_symbol_features import (
    aggregate_trades_to_minute_features,
    compute_hour_of_week_baselines,
)
from cg_batch.jobs.gold_wallet_edges import aggregate_transfers_to_edges
from cg_batch.jobs.silver_token_transfers import parse_raw_token_amount
from cryptoguard_common.contracts import validate

T0 = 1_794_812_400_000_000


def test_binance_vision_checksum_and_canonical_zip():
    csv_body = "101,90000.0,0.01,900.0,1794812400123456,False,True\n"
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        zf.writestr("BTCUSDT-trades-2026-11-16.csv", csv_body)
    zip_bytes = buf.getvalue()
    digest = hashlib.sha256(zip_bytes).hexdigest()
    assert verify_sha256(zip_bytes, f"{digest}  BTCUSDT-trades-2026-11-16.zip")
    rows = list(parse_binance_trades_zip(zip_bytes, "BTCUSDT", ingest_ts_us=T0 + 1000))
    assert len(rows) == 1
    validate(rows[0], "canonical_trade.v1")
    assert rows[0]["taker_side"] == "buy"


def test_ofac_darklist_pump_and_gdelt_parsers():
    pytest.importorskip("defusedxml")
    ofac_xml = b"""<?xml version="1.0" encoding="utf-8"?>
    <Sanctions>
      <ReferenceValueSets><FeatureTypeValues><FeatureType ID="900">Digital Currency Address - ETH</FeatureType></FeatureTypeValues></ReferenceValueSets>
      <DistinctParties><DistinctParty FixedRef="1"><Profile><Feature FeatureTypeID="900"><FeatureVersion>
        <DatePeriod><Start><Year>2022</Year><Month>08</Month><Day>08</Day></Start></DatePeriod>
        <VersionDetail>0xAbCdEf0123456789012345678901234567890123</VersionDetail>
      </FeatureVersion></Feature></Profile></DistinctParty></DistinctParties>
    </Sanctions>"""
    parsed = parse_ofac_addresses(ofac_xml)
    assert len(parsed) == 1 and parsed[0]["address"] == "0xabcdef0123456789012345678901234567890123"

    dl_rows = parse_darklist_json(
        '[{"address": "0x1111111111111111111111111111111111111111", "comment": "phishing", "date": "2025-01-01"}]'
    )
    assert len(dl_rows) == 1 and dl_rows[0]["comment"] == "phishing"

    pump_rows = parse_pump_csv("symbol,exchange,announced_at\nBTC-USDT,binance,2026-11-16T07:00:00Z\n")
    assert len(pump_rows) == 1 and pump_rows[0]["announce_ts_us"] == T0

    gdelt_rows = filter_gdelt_gkg_rows(
        [
            "1\t20261116\tsrc\tsrc\thttps://news.example/one-day\t\t\tGENERAL",
            "2\t20261116\tsrc\tsrc\thttps://news.example/one-crypto\t\t\tCRYPTOCURRENCY;BINANCE",
        ],
        ["ONE"],
    )
    assert len(gdelt_rows) == 1 and gdelt_rows[0]["record_id"] == "2"


def test_wallet_risk_subgraph_and_gold_transforms():
    edges = [
        Edge("0xbad", "0xmid1", total_usd=80_000.0, tx_count=2, first_ts_us=T0, last_ts_us=T0 + 600_000_000),
        Edge("0xclean", "0xmid1", total_usd=20_000.0, tx_count=1, first_ts_us=T0, last_ts_us=T0),
        Edge("0xmid1", "0xex", total_usd=90_000.0, tx_count=1, first_ts_us=T0 + 1_000_000_000, last_ts_us=T0 + 1_000_000_000),
        Edge("0xex", "0xinnocent", total_usd=50_000.0, tx_count=1, first_ts_us=T0 + 2_000_000_000, last_ts_us=T0 + 2_000_000_000),
    ]
    rows = compute_wallet_risk(edges, {"0xbad": {"confidence": 1.0, "sources": ["ofac"]}}, ["0xex"], reference_ts_us=T0 + 10_000_000_000)
    by_addr = {r["address"]: r for r in rows}
    assert by_addr["0xbad"]["risk_score"] == 1.0
    assert by_addr["0xmid1"]["taint_score"] > 0.35
    assert by_addr["0xex"]["risk_score"] == 0.0 and by_addr["0xinnocent"]["risk_score"] == 0.0
    h = format_redis_wallet_risk_hash(by_addr["0xmid1"])
    assert h["hops"] == "1"

    sg = extract_wallet_subgraph(edges, by_addr, "0xmid1", max_hops=2)
    assert sg["center"] == "0xmid1" and len(sg["nodes"]) >= 3

    assert parse_raw_token_amount("0x3b9aca00", 6) == pytest.approx(1000.0)
    k_rows = parse_kafka_canonical_jsonl(
        b'{"event_id":"binance:BTCUSDT:1","exchange":"binance","symbol":"BTC-USDT","trade_id":"1","price":90000,"qty":0.1,"quote_qty":9000,"quote_qty_usd":9000,"taker_side":"buy","event_ts_us":1794812400121000}\n',
        "2026-11-16",
    )
    assert len(k_rows) == 1 and k_rows[0]["symbol"] == "BTC-USDT"

    feats = aggregate_trades_to_minute_features(
        [
            {"exchange": "binance", "symbol": "BTC-USDT", "trade_id": "1", "price": 1.0, "qty": 100.0, "quote_qty": 100.0, "quote_qty_usd": 100.0, "taker_side": "buy", "event_ts_us": T0 + 1_000_000},
            {"exchange": "binance", "symbol": "BTC-USDT", "trade_id": "2", "price": 1.2, "qty": 200.0, "quote_qty": 240.0, "quote_qty_usd": 240.0, "taker_side": "buy", "event_ts_us": T0 + 2_000_000},
        ]
    )
    assert len(feats) == 1 and feats[0]["volume_usd"] == 340.0
    assert len(compute_hour_of_week_baselines(feats)) == 1

    e_agg = aggregate_transfers_to_edges(
        [
            {"from_address": "0xA", "to_address": "0xB", "amount_usd": 500.0, "block_ts_us": T0, "status": "confirmed"},
            {"from_address": "0xA", "to_address": "0xB", "amount_usd": 700.0, "block_ts_us": T0 + 1000, "status": "reorged"},
        ]
    )
    assert len(e_agg) == 1 and e_agg[0]["total_usd"] == 500.0

    matched = match_cases_to_pump_events(
        [{"case_id": "c1", "exchange": "binance", "symbol": "BTC-USDT", "first_alert_ts_us": T0 + 60_000_000}],
        [{"pump_id": "p1", "exchange": "binance", "symbol": "BTC-USDT", "announce_ts_us": T0}],
    )
    assert matched[0]["is_true_pump"] is True

    dq = compute_dq_metrics("binance", "2026-11-16", 1000, duplicate_records=10, schema_errors=5, lags_ms=[50, 120, 400], dlq_count=5)
    assert dq["p95_lag_ms"] == 400.0

    g_edges, seeds, gt_bad, eval_nodes, exs = generate_demo_aml_graph()
    rep = evaluate_taint_on_graph(g_edges, seeds, gt_bad, eval_nodes, exchange_wallets=exs)
    assert rep["beats_baseline_roc_auc"] is True


def test_airflow_dags_syntax():
    dags_dir = Path(__file__).resolve().parents[1] / "airflow" / "dags"
    for name in ("daily_bronze_ingest.py", "daily_lakehouse_etl.py", "gdelt_15m_ingest.py"):
        src = (dags_dir / name).read_text(encoding="utf-8")
        ast.parse(src)
