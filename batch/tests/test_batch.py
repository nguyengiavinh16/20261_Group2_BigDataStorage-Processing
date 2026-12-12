import gzip
import hashlib
import io
import json
import sys
import zipfile
from pathlib import Path

import pytest

from cg_batch.bronze_store import (
    BronzeStore,
    bronze_key_aws_eth,
    bronze_key_binance_vision,
    bronze_key_darklist,
    bronze_key_gdelt,
    bronze_key_kafka,
    bronze_key_ofac,
    bronze_key_pump_dataset,
    enforce_data_budget,
)
from cg_batch.graph.taint import hops_from_seeds, propagate_taint
from cg_batch.ingest.binance_vision import (
    ChecksumMismatchError,
    parse_binance_trades_zip,
    verify_sha256,
)
from cg_batch.ingest.darklist import parse_darklist_json
from cg_batch.ingest.gdelt import filter_gdelt_gkg_rows
from cg_batch.ingest.ofac import parse_ofac_addresses
from cg_batch.ingest.pump_dataset import parse_pump_csv
from cg_batch.jobs.bronze_to_silver_trades import parse_kafka_canonical_jsonl
from cg_batch.jobs.silver_labels import reconcile_label_snapshots
from cg_batch.jobs.silver_minute_price import parse_binance_klines_zip
from cg_batch.jobs.silver_onchain_transfers import resolve_aws_columns
from cg_batch.spark_session import spark_conf
from cryptoguard_common.config import load_config
from cryptoguard_common.contracts import validate

#   bad ──100──▶ a ──50──▶ b
#   clean ─100─▶ a          b ──10──▶ exch ──10──▶ c
EDGES = [
    ("bad", "a", 100.0),
    ("clean", "a", 100.0),
    ("a", "b", 50.0),
    ("b", "exch", 10.0),
    ("exch", "c", 10.0),
]


def test_taint_haircut_and_decay():
    t = propagate_taint(EDGES, {"bad"}, decay=0.5, max_hops=3, exchange_wallets=frozenset({"exch"}))
    assert t["bad"] == 1.0
    assert t["a"] == pytest.approx(0.25)  # 0.5 * (1.0*100)/200
    assert t["b"] == pytest.approx(0.125)  # 0.5 * 0.25
    assert t["exch"] == pytest.approx(0.0625)  # exchange receives taint...
    assert "c" not in t  # ...but does not propagate it


def test_hops():
    d = hops_from_seeds(EDGES, {"bad"}, max_hops=3, exchange_wallets=frozenset({"exch"}))
    assert d == {"bad": 0, "a": 1, "b": 2, "exch": 3}


def test_spark_conf_uses_config():
    conf = spark_conf(load_config("local", env={}))
    assert conf["spark.sql.catalog.cg.catalog-impl"] == "org.apache.iceberg.jdbc.JdbcCatalog"
    assert conf["spark.sql.catalog.cg.uri"] == "jdbc:postgresql://localhost:30432/iceberg_catalog"
    assert conf["spark.sql.catalog.cg.warehouse"] == "s3://cg-lake/warehouse"


def test_bronze_store_keys_local_dir_and_budget(tmp_path):
    cfg = load_config("local", env={})
    assert bronze_key_binance_vision("trades", "BTCUSDT", "2026-11-16") == (
        "bronze/binance_vision/spot/trades/BTCUSDT/2026-11-16.zip"
    )
    assert bronze_key_aws_eth("2026-11-16", "part-0.parquet") == (
        "bronze/aws_eth/token_transfers/date=2026-11-16/part-0.parquet"
    )
    assert bronze_key_ofac("2026-11-16") == "bronze/ofac/sdn/2026-11-16.xml"
    assert bronze_key_darklist("2026-11-16") == "bronze/darklist/2026-11-16.json"
    assert bronze_key_pump_dataset() == "bronze/pump_dataset/pump_telegram.csv"
    assert bronze_key_gdelt("2026-11-16", "a.gkg.csv.zip") == "bronze/gdelt/date=2026-11-16/a.gkg.csv.zip"
    assert bronze_key_kafka("alerts.v1", "2026-11-16", 7, "0-1.jsonl.gz") == (
        "bronze/kafka/alerts.v1/dt=2026-11-16/hour=07/0-1.jsonl.gz"
    )

    store = BronzeStore(cfg, local_dir=tmp_path)
    key = bronze_key_darklist("2026-11-16")
    store.put_bytes(key, b"[]")
    assert store.exists(key)
    assert store.get_bytes(key) == b"[]"
    assert store.list_keys("bronze/darklist/") == [key]

    with pytest.raises(ValueError):
        enforce_data_budget(cfg, symbols=["S"] * 100)


def test_binance_vision_zip_sha256_and_klines():
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        zf.writestr(
            "PEPEUSDT-trades-2026-11-16.csv",
            "10,0.00002,1000,0.02,1794812400121,False,True\n"
            "11,0.000021,2000,0.042,1794812401121000,True,True\n",
        )
    zbytes = buf.getvalue()
    sha = hashlib.sha256(zbytes).hexdigest()
    assert verify_sha256(zbytes, f"{sha}  PEPEUSDT-trades-2026-11-16.zip") == sha
    with pytest.raises(ChecksumMismatchError):
        verify_sha256(zbytes, "0" * 64 + "  bad.zip")

    rows = parse_binance_trades_zip(zbytes, "PEPEUSDT")
    assert len(rows) == 2
    assert rows[0]["taker_side"] == "buy" and rows[0]["event_ts_us"] == 1794812400121000
    assert rows[1]["taker_side"] == "sell" and rows[1]["event_ts_us"] == 1794812401121000
    for r in rows:
        validate(r, "canonical_trade.v1")

    kl_buf = io.BytesIO()
    with zipfile.ZipFile(kl_buf, "w") as zf:
        zf.writestr("ETHUSDT-1m.csv", "1794812400000,3000,3010,2990,3005.5,10,1794812459999,30055,5,5,15027,0\n")
    prices = parse_binance_klines_zip(kl_buf.getvalue(), "ETHUSDT")
    assert {(p["asset"], p["price_usd"]) for p in prices} == {("ETH", 3005.5), ("WETH", 3005.5)}


def test_labels_ofac_darklist_pump_and_gdelt():
    ofac_xml_d1 = """<?xml version="1.0"?>
    <Sanctions xmlns="http://www.un.org/sanctions/1.0">
      <ReferenceValueSets><FeatureTypeValues>
        <FeatureType ID="1">Digital Currency Address - ETH</FeatureType>
      </FeatureTypeValues></ReferenceValueSets>
      <DistinctParties><DistinctParty FixedRef="1">
        <Profile><Identity><Alias Primary="true"><DocumentedName><DocumentedNamePart>
          <NamePartValue>BadActor</NamePartValue>
        </DocumentedNamePart></DocumentedName></Alias></Identity>
        <Feature FeatureTypeID="1"><FeatureVersion>
          <VersionDetail>0xBAD0000000000000000000000000000000000001</VersionDetail>
        </FeatureVersion></Feature></Profile>
      </DistinctParty></DistinctParties>
    </Sanctions>"""
    ofac_xml_d2 = ofac_xml_d1.replace("00000001", "00000002")
    dark_json = json.dumps(
        [{"address": "0xSCAM000000000000000000000000000000000003", "comment": "phish", "date": "2026-11-15"}]
    )
    pump_csv = "symbol,exchange,announced_at,source\nPEPE,binance,2026-11-16T07:00:00Z,tg1\n"

    labels = reconcile_label_snapshots(
        {"2026-11-15": parse_ofac_addresses(ofac_xml_d1), "2026-11-16": parse_ofac_addresses(ofac_xml_d2)},
        {"2026-11-16": parse_darklist_json(dark_json)},
        parse_pump_csv(pump_csv),
    )
    assert len(labels) == 3
    by_entity = {r["entity_id"]: r for r in labels}
    assert by_entity["0xbad0000000000000000000000000000000000001"]["valid_to_ts_us"] is not None
    assert by_entity["0xbad0000000000000000000000000000000000002"]["valid_to_ts_us"] is None

    hits = filter_gdelt_gkg_rows(
        [
            "1\t20261116\ta\tb\thttps://ex.com/funny-meme-cats\tc\td\tHUMOR\t",
            "2\t20261116\ta\tb\thttps://ex.com/meme-token-binance\tc\td\tCRYPTO\t",
        ],
        ["MEME"],
    )
    assert len(hits) == 1 and hits[0]["url"].endswith("meme-token-binance")


def test_silver_helpers_and_dags_import():
    cols = resolve_aws_columns(
        ["contract_address", "sender", "recipient", "value_string", "tx_hash", "evt_index", "block_num", "block_ts"]
    )
    assert cols["token_address"] == "contract_address" and cols["tx_hash"] == "tx_hash"

    sample_trade = {
        "schema_version": "1.0",
        "event_id": "binance:BTCUSDT:1",
        "exchange": "binance",
        "symbol": "BTC-USDT",
        "base": "BTC",
        "quote": "USDT",
        "native_symbol": "BTCUSDT",
        "trade_id": "1",
        "price": 90000.0,
        "qty": 0.1,
        "quote_qty": 9000.0,
        "quote_qty_usd": 9000.0,
        "taker_side": "buy",
        "event_ts_us": 1794812400000000,
        "ingest_ts_us": 1794812400010000,
        "replay_run_id": None,
    }
    gz = gzip.compress((json.dumps(sample_trade) + "\n{bad\n").encode("utf-8"))
    rows, rej = parse_kafka_canonical_jsonl(gz)
    assert len(rows) == 1 and rows[0]["source"] == "live" and rej == 1

    dags_dir = str(Path(__file__).resolve().parents[1] / "airflow" / "dags")
    if dags_dir not in sys.path:
        sys.path.insert(0, dags_dir)
    import binance_vision_daily  # noqa: E402

    plan = binance_vision_daily.build_plan("2026-11-16", load_config("local", env={}))
    assert [item["symbol"] for item in plan] == ["BTCUSDT", "ETHUSDT"]
