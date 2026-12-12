"""Unified end-to-end offline demo (R2 Collect & Normalize -> Bronze Archive -> R4 Batch/Silver/Graph -> R3 Real-time Detection).

Runs 100% locally without Docker, Kafka, MinIO, Spark, or Flink, and validates EVERY message against
the v1 JSON Schemas in contracts/schemas/.

Usage:
    python demo_offline.py
    python demo_offline.py --keep-dir ./demo_bronze
"""

from __future__ import annotations

import argparse
import hashlib
import io
import json
import sys
import tempfile
import zipfile
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parent
for rel in (
    "libs/common/src",
    "ingest/src",
    "streaming/normalizer/src",
    "streaming/detector/src",
    "batch/src",
    "serving/src",
):
    p = str(ROOT / rel)
    if p not in sys.path:
        sys.path.insert(0, p)

from archiver.bronze_archiver import BronzeArchiver  # noqa: E402
from cg_batch.bronze_store import (  # noqa: E402
    BronzeStore,
    bronze_key_binance_vision,
    bronze_key_darklist,
    bronze_key_gdelt,
    bronze_key_ofac,
    bronze_key_pump_dataset,
)
from cg_batch.exports import (  # noqa: E402
    export_baselines_to_redis,
    export_exchange_wallets_to_redis,
    export_wallet_risk_to_mongo,
    export_wallet_risk_to_redis,
    load_exchange_wallets,
    redis_baseline_key,
)
from cg_batch.graph.taint import propagate_taint  # noqa: E402
from cg_batch.ingest.binance_vision import parse_binance_trades_zip, verify_sha256  # noqa: E402
from cg_batch.ingest.darklist import parse_darklist_json  # noqa: E402
from cg_batch.ingest.gdelt import filter_gdelt_gkg_rows  # noqa: E402
from cg_batch.ingest.ofac import parse_ofac_addresses  # noqa: E402
from cg_batch.ingest.pump_dataset import parse_pump_csv  # noqa: E402
from cg_batch.jobs.bronze_to_silver_trades import parse_kafka_canonical_jsonl  # noqa: E402
from cg_batch.jobs.data_quality import aggregate_data_quality_daily  # noqa: E402
from cg_batch.jobs.gold_pump_cases import build_pump_cases  # noqa: E402
from cg_batch.jobs.gold_symbol_features import (  # noqa: E402
    compute_symbol_baselines,
    compute_symbol_features_1m,
)
from cg_batch.jobs.silver_labels import reconcile_label_snapshots  # noqa: E402
from cg_batch.jobs.silver_minute_price import parse_binance_klines_zip  # noqa: E402
from cg_batch.jobs.wallet_graph import aggregate_wallet_edges, compute_wallet_risk  # noqa: E402
from cg_serving.sink import MongoSinkProcessor  # noqa: E402
from collectors.binance import BinanceCollector  # noqa: E402
from collectors.coinbase import CoinbaseCollector  # noqa: E402
from collectors.eth_rpc import EthRpcCollector  # noqa: E402
from collectors.kraken import KrakenCollector  # noqa: E402
from collectors.okx import OkxCollector  # noqa: E402
from cryptoguard_common.config import load_config  # noqa: E402
from cryptoguard_common.contracts import validate  # noqa: E402
from cryptoguard_common.features import window_features  # noqa: E402
from cryptoguard_common.timeutil import US_PER_SECOND, floor_to_window  # noqa: E402
from detector.baseline import (  # noqa: E402
    BaselineLookup,
    BaselineSettings,
    RedisBaseline,
    RedisBaselineReader,
    score_feature,
)
from detector.cases import CaseTracker, advance_case, build_alert  # noqa: E402
from detector.validation import SourceRecord, validate_trade  # noqa: E402
from detector.wallet_lookup import lookup_wallets  # noqa: E402
from normalizer.normalize import NormalizerPipeline  # noqa: E402


class _InMemoryRedis:
    def __init__(self) -> None:
        self.data: dict[str, str] = {}

    def set(self, key: str, value: str, ex: int | None = None) -> bool:
        _ = ex
        self.data[key] = value
        return True

    def get(self, key: str) -> str | None:
        return self.data.get(key)


class _UpdateRes:
    def __init__(self, upserted_id=None, matched_count: int = 0) -> None:
        self.upserted_id = upserted_id
        self.matched_count = matched_count


class _InMemoryCollection:
    def __init__(self) -> None:
        self.docs: dict[str, dict] = {}

    def find_one(self, query: dict) -> dict | None:
        return self.docs.get(query["_id"])

    def replace_one(self, query: dict, doc: dict, upsert: bool = False) -> _UpdateRes:
        key = doc.get("_id") or query.get("_id") or (
            f"{query['symbol']}:{query['exchange']}:{query['window_start_ts_us']}"
        )
        existed = key in self.docs
        if existed or upsert:
            self.docs[key] = dict(doc)
        return _UpdateRes(upserted_id=None if existed else key, matched_count=1 if existed else 0)


class _InMemoryMongoDB(dict):
    def __getitem__(self, name: str) -> _InMemoryCollection:
        if name not in self:
            self[name] = _InMemoryCollection()
        return super().__getitem__(name)


def _banner(title: str) -> None:
    print("\n" + "=" * 78)
    print(f"  {title}")
    print("=" * 78)


def run_demo(keep_dir: str | None = None) -> dict:
    cfg = load_config("local", env={})
    tmp_ctx = None if keep_dir else tempfile.TemporaryDirectory(prefix="cg_demo_")
    bronze_dir = Path(keep_dir) if keep_dir else Path(tmp_ctx.name)

    try:
        bronze = BronzeStore(cfg, local_dir=bronze_dir)
        pipeline = NormalizerPipeline(required_confirmations=12)
        archiver = BronzeArchiver(cfg, local_dir=bronze_dir)

        # ------------------------------------------------------------------
        # STAGE 1 & 2: Collect + Normalize (4 CEX + ETH + DLQ + Dedup + Gap)
        # ------------------------------------------------------------------
        _banner("STAGE 1 & 2: COLLECT & NORMALIZE (R2) -> RawEnvelope v1 & CanonicalTrade v1")
        published: list[tuple[str, str | None, dict]] = []

        def sink(topic_name: str, key: str | None, env: dict) -> None:
            validate(env, "raw_envelope.v1")
            published.append((topic_name, key, env))

        b_col = BinanceCollector(cfg["exchanges"]["binance"], ["PEPEUSDT"], sink, "raw.trades.binance.v1")
        c_col = CoinbaseCollector(cfg["exchanges"]["coinbase"], ["PEPE-USD"], sink, "raw.trades.coinbase.v1")
        k_col = KrakenCollector(cfg["exchanges"]["kraken"], ["XBT/USD"], sink, "raw.trades.kraken.v1")
        o_col = OkxCollector(cfg["exchanges"]["okx"], ["PEPE-USDT"], sink, "raw.trades.okx.v1")
        e_col = EthRpcCollector(
            cfg["ethereum"],
            ["0xdac17f958d2ee523a2206206994597c13d831ec7"],
            sink,
            "raw.eth.transfers.v1",
        )

        # Binance m=False -> taker BUY; next trade jumps id 100 -> 105 (gap=4)
        b_col.handle_raw(
            json.dumps({"stream": "pepeusdt@trade", "data": {"e": "trade", "s": "PEPEUSDT", "t": 100, "p": "0.0000201", "q": "5000000", "T": 1794812400121, "m": False}}),
            "b-demo",
            0,
        )
        b_col.handle_raw(
            json.dumps({"stream": "pepeusdt@trade", "data": {"e": "trade", "s": "PEPEUSDT", "t": 105, "p": "0.0000202", "q": "1000000", "T": 1794812401121, "m": True}}),
            "b-demo",
            1,
        )
        # Duplicate trade_id=100 (dropped by dedup)
        b_col.handle_raw(
            json.dumps({"stream": "pepeusdt@trade", "data": {"e": "trade", "s": "PEPEUSDT", "t": 100, "p": "0.0000201", "q": "5000000", "T": 1794812400121, "m": False}}),
            "b-demo",
            2,
        )
        # Coinbase side='buy' (MAKER) -> taker='sell'
        c_col.handle_raw(
            json.dumps({"type": "match", "trade_id": 42, "product_id": "PEPE-USD", "price": "0.0000201", "size": "100000", "side": "buy", "time": "2026-11-16T07:00:02.500000Z"}),
            "c-demo",
            0,
        )
        # Kraken XBT/USD -> BTC-USD
        k_col.handle_raw(
            json.dumps({"channel": "trade", "type": "update", "data": [{"symbol": "XBT/USD", "trade_id": 99, "price": 91000.0, "qty": 0.25, "side": "buy", "timestamp": "2026-11-16T07:00:03.100000Z"}]}),
            "k-demo",
            0,
        )
        # OKX multi-trade
        o_col.handle_raw(
            json.dumps({"arg": {"channel": "trades", "instId": "PEPE-USDT"}, "data": [{"instId": "PEPE-USDT", "tradeId": "777", "px": "0.0000203", "sz": "250000", "side": "buy", "ts": "1794812404000"}]}),
            "o-demo",
            0,
        )
        # Corrupted JSON -> DLQ
        b_col.handle_raw("{malformed-json", "b-demo", 3)

        # ETH newHead + USDT transfer + reorg retracted
        e_col.handle_raw(
            json.dumps({"jsonrpc": "2.0", "method": "eth_subscription", "params": {"result": {"number": "0x1464b68", "parentHash": "0x" + "1" * 64}}}),
            "e-demo",
            0,
        )
        usdt_log = {
            "address": "0xdac17f958d2ee523a2206206994597c13d831ec7",
            "transactionHash": "0x" + "a" * 64,
            "blockNumber": "0x1464b5b",
            "logIndex": "0x2",
            "topics": [
                "0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef",
                "0x000000000000000000000000bad0000000000000000000000000000000000001",
                "0x00000000000000000000000028c6c06298d514db089934071355e5743bf21d60",
            ],
            "data": "0x00000000000000000000000000000000000000000000000000000005d21dba00",
            "removed": False,
        }
        e_col.handle_raw(
            json.dumps({"jsonrpc": "2.0", "method": "eth_subscription", "params": {"result": usdt_log}}),
            "e-demo",
            1,
        )
        e_col.handle_raw(
            json.dumps({"jsonrpc": "2.0", "method": "eth_subscription", "params": {"result": {**usdt_log, "removed": True}}}),
            "e-demo",
            2,
        )

        canonical_trades: list[dict] = []
        canonical_transfers: list[dict] = []
        dlq_records: list[dict] = []

        for idx, (t_name, k, env) in enumerate(published):
            raw_bytes = json.dumps(env, separators=(",", ":")).encode("utf-8")
            archiver.ingest_record(t_name, 0, raw_bytes, offset=idx)
            if t_name == "raw.eth.transfers.v1":
                trs, dlqs = pipeline.process_onchain_raw(
                    raw_bytes.decode("utf-8"), source_topic=t_name, partition=0, offset=idx, key=k
                )
                for tr in trs:
                    validate(tr, "onchain_transfer.v1")
                    canonical_transfers.append(tr)
                    archiver.ingest_record(
                        "canonical.onchain_transfers.v1",
                        0,
                        json.dumps(tr, separators=(",", ":")).encode("utf-8"),
                        offset=idx,
                    )
                dlq_records.extend(dlqs)
            else:
                trs, dlqs = pipeline.process_trade_raw(
                    raw_bytes.decode("utf-8"), source_topic=t_name, partition=0, offset=idx, key=k
                )
                for tr in trs:
                    validate(tr, "canonical_trade.v1")
                    canonical_trades.append(tr)
                    archiver.ingest_record(
                        "canonical.trades.v1",
                        0,
                        json.dumps(tr, separators=(",", ":")).encode("utf-8"),
                        offset=idx,
                    )
                dlq_records.extend(dlqs)

        # ------------------------------------------------------------------
        # STAGE 3: Bronze Archive (.jsonl.gz)
        # ------------------------------------------------------------------
        _banner("STAGE 3: BRONZE ARCHIVE (R2 -> .jsonl.gz)")
        archived_files = archiver.flush_all()
        print(
            f"Trades={len(canonical_trades)}, Transfers={len(canonical_transfers)}, "
            f"DedupDropped={pipeline.stats.duplicates_dropped}, Gaps={pipeline.stats.gaps_detected}, "
            f"DLQ={len(dlq_records)}, ArchivedObjects={len(archived_files)}"
        )

        # ------------------------------------------------------------------
        # STAGE 4: Batch Ingest & Silver Processing (R4)
        # ------------------------------------------------------------------
        _banner("STAGE 4: BATCH INGEST, SILVER ETL & GRAPH TAINT (R4)")
        # 4a. Binance Vision zip (both 13-digit ms and 16-digit µs) + SHA-256
        bv_buf = io.BytesIO()
        with zipfile.ZipFile(bv_buf, "w") as zf:
            zf.writestr(
                "PEPEUSDT-trades-2026-11-16.csv",
                "1,0.00002,1000000,20.0,1794812400121,False,True\n"
                "2,0.000021,2000000,42.0,1794812405121000,True,True\n",
            )
        bv_bytes = bv_buf.getvalue()
        bv_sha = hashlib.sha256(bv_bytes).hexdigest()
        verify_sha256(bv_bytes, f"{bv_sha}  PEPEUSDT-trades-2026-11-16.zip")
        bronze.put_bytes(
            bronze_key_binance_vision("trades", "PEPEUSDT", "2026-11-16", bronze.bronze_prefix),
            bv_bytes,
        )
        bv_rows = parse_binance_trades_zip(bv_bytes, "PEPEUSDT")
        for r in bv_rows:
            validate(r, "canonical_trade.v1")

        # 4b. Klines 1m -> ETH + WETH prices
        kl_buf = io.BytesIO()
        with zipfile.ZipFile(kl_buf, "w") as zf:
            zf.writestr(
                "ETHUSDT-1m-2026-11-16.csv",
                "1794812400000,3100,3120,3095,3115.5,100,1794812459999,311550,50,50,155775,0\n",
            )
        price_rows = parse_binance_klines_zip(kl_buf.getvalue(), "ETHUSDT")

        # 4c. OFAC XML + Darklist JSON (with delisting) + Pump CSV -> Label v1
        ofac_d1 = """<?xml version="1.0" encoding="utf-8"?>
        <Sanctions xmlns="http://www.un.org/sanctions/1.0">
          <ReferenceValueSets><FeatureTypeValues>
            <FeatureType ID="9001">Digital Currency Address - ETH</FeatureType>
          </FeatureTypeValues></ReferenceValueSets>
          <DistinctParties>
            <DistinctParty FixedRef="101"><Profile><Identity><Alias Primary="true">
              <DocumentedName><DocumentedNamePart><NamePartValue>Lazarus</NamePartValue></DocumentedNamePart></DocumentedName>
            </Alias></Identity><Feature FeatureTypeID="9001"><FeatureVersion>
              <VersionDetail>0xBAD0000000000000000000000000000000000001</VersionDetail>
            </FeatureVersion></Feature></Profile></DistinctParty>
          </DistinctParties>
        </Sanctions>"""
        ofac_d2 = ofac_d1.replace("0xBAD0000000000000000000000000000000000001", "0xBAD0000000000000000000000000000000000002")
        dark_d1 = json.dumps([{"address": "0xscam000000000000000000000000000000000003", "comment": "phish", "date": "2026-11-15"}])
        pump_csv = "symbol,exchange,announced_at,source\nPEPE,binance,2026-11-16T07:05:00Z,demo_tg\n"

        bronze.put_bytes(bronze_key_ofac("2026-11-15", bronze.bronze_prefix), ofac_d1.encode("utf-8"))
        bronze.put_bytes(bronze_key_ofac("2026-11-16", bronze.bronze_prefix), ofac_d2.encode("utf-8"))
        bronze.put_bytes(bronze_key_darklist("2026-11-16", bronze.bronze_prefix), dark_d1.encode("utf-8"))
        bronze.put_bytes(bronze_key_pump_dataset("pump_telegram.csv", bronze.bronze_prefix), pump_csv.encode("utf-8"))

        labels = reconcile_label_snapshots(
            {"2026-11-15": parse_ofac_addresses(ofac_d1), "2026-11-16": parse_ofac_addresses(ofac_d2)},
            {"2026-11-16": parse_darklist_json(dark_d1)},
            parse_pump_csv(pump_csv),
        )
        # Verify archived canonical.trades.v1 reads back cleanly for Silver
        canon_archives = [
            k for k in bronze.list_keys(f"{bronze.bronze_prefix}/kafka/canonical.trades.v1/")
        ]
        silver_from_kafka, rej = parse_kafka_canonical_jsonl(bronze.get_bytes(canon_archives[0]))

        # 4d. GDELT ambiguous ticker filter + Graph taint propagation
        gdelt_hits = filter_gdelt_gkg_rows(
            [
                "1\t20261116\ta\tb\thttps://news.example/funny-meme-cats\tc\td\tHUMOR\t",
                "2\t20261116\ta\tb\thttps://news.example/pepe-crypto-rally\tc\td\tCRYPTO;BINANCE\t",
            ],
            ["MEME", "PEPE"],
        )
        bronze.put_bytes(bronze_key_gdelt("2026-11-16", "sample.txt", bronze.bronze_prefix), b"ok")
        taint = propagate_taint(
            [
                ("0xbad0000000000000000000000000000000000001", "0xhop1", 25000.0),
                ("0xhop1", "0x28c6c06298d514db089934071355e5743bf21d60", 25000.0),
                ("0x28c6c06298d514db089934071355e5743bf21d60", "0xinnocent", 1000.0),
            ],
            seeds={"0xbad0000000000000000000000000000000000001"},
            exchange_wallets=frozenset({"0x28c6c06298d514db089934071355e5743bf21d60"}),
        )
        print(
            f"BinanceVisionRows={len(bv_rows)}, MinutePrices={len(price_rows)}, "
            f"Labels(v1)={len(labels)}, SilverFromKafka={len(silver_from_kafka)} (rej={rej}), "
            f"GdeltHits={len(gdelt_hits)}, Taint(innocent_stopped)={'0xinnocent' not in taint}"
        )

        # ------------------------------------------------------------------
        # STAGE 5: Real-time Detection (R3 Detector Pipeline -> Alert v1)
        # ------------------------------------------------------------------
        _banner("STAGE 5: REAL-TIME DETECTION (R3) -> SymbolFeatures1m v1 & Alert v1")
        base_ms = 1794812700_000  # 2026-11-16T07:05:00Z
        burst_trades: list[dict] = []
        for i in range(25):
            raw_env = json.dumps(
                {
                    "schema_version": "1.0",
                    "source": "binance",
                    "channel": "trade",
                    "native_symbol": "PEPEUSDT",
                    "ingest_ts_us": (base_ms + i * 1000) * 1000 + 50_000,
                    "collector_id": "demo-col",
                    "conn_id": "b-pump",
                    "seq": i,
                    "replay_run_id": None,
                    "payload": {
                        "e": "trade",
                        "s": "PEPEUSDT",
                        "t": 9000 + i,
                        "p": f"{0.0000200 + i * 0.00000025:.8f}",
                        "q": "25000000",
                        "T": base_ms + i * 1000,
                        "m": False,  # aggressive taker buys
                    },
                }
            )
            norm_out, _ = pipeline.process_trade_raw(raw_env, source_topic="raw.trades.binance.v1")
            for t in norm_out:
                vt = validate_trade(
                    SourceRecord(
                        record_key=t["symbol"].encode("utf-8"),
                        record_value=json.dumps(t).encode("utf-8"),
                        source_topic="canonical.trades.v1",
                        source_partition=0,
                        source_offset=i,
                    ),
                    mode="live",
                )
                burst_trades.append(vt.trade)

        win_start = floor_to_window(burst_trades[0]["event_ts_us"], 60)
        feat = window_features(
            burst_trades,
            symbol="PEPE-USDT",
            exchange="binance",
            window_seconds=60,
            window_start_ts_us=win_start,
            computed_at_ts_us=win_start + 65 * US_PER_SECOND,
        )
        assert feat is not None
        validate(feat, "symbol_features_1m.v1")

        # Score against a Redis baseline snapshot and evaluate R3 pump-v1 rule
        as_of = datetime.fromtimestamp(win_start // US_PER_SECOND, tz=timezone.utc).date()
        lookup = BaselineLookup(
            RedisBaseline(mean=500.0, std=100.0, n_windows=10, as_of_date=as_of),
            "hit",
        )
        scored, _ = score_feature(feat, lookup, None, BaselineSettings())
        progress, hit = advance_case(
            None,
            scored,
            cfg["detector"]["pump_rule"],
            cfg["detector"]["dump_rule"],
            gap_us=cfg["detector"]["case_merge_minutes"] * 60 * US_PER_SECOND,
        )
        assert hit is not None and progress.case is not None
        tracker = CaseTracker(cfg["detector"]["case_merge_minutes"])
        case_id = tracker.assign(
            feat["symbol"],
            feat["exchange"],
            feat["window_start_ts_us"],
            feat["window_end_ts_us"],
            hit.alert_type,
        )
        alert = build_alert(hit, scored.feature, case_id)
        validate(alert, "alert.v1")
        print(
            f"Emitted Alert v1: type={alert['alert_type']} symbol={alert['symbol']} "
            f"severity={alert['severity']} risk={alert['risk_score']} "
            f"reasons={[r['code'] for r in alert['reasons']]}"
        )

        # ------------------------------------------------------------------
        # STAGE 6: Gold Lakehouse, Redis/Mongo Exports & Serving Sink (R4+R5)
        # ------------------------------------------------------------------
        _banner("STAGE 6: GOLD LAKEHOUSE, REDIS/MONGO EXPORTS & SERVING SINK (R4 + R5)")
        gold_computed_us = win_start + 120 * US_PER_SECOND
        gold_features = compute_symbol_features_1m(
            canonical_trades + burst_trades,
            computed_at_ts_us=gold_computed_us,
        )
        gold_baselines = compute_symbol_baselines(
            gold_features, as_of_date="2026-11-16", baseline_days=7
        )
        gold_pumps = build_pump_cases(labels, {"PEPE-USDT": {"2026-11-16"}})

        confirmed_transfer = {
            "from_address": "0xbad0000000000000000000000000000000000002",
            "to_address": "0x28c6c06298d514db089934071355e5743bf21d60",
            "token_symbol": "USDT",
            "amount_usd": 25000.0,
            "block_ts_us": win_start - 10 * US_PER_SECOND,
            "status": "confirmed",
        }
        wallet_edges = aggregate_wallet_edges([confirmed_transfer], as_of_date="2026-11-16")
        ex_map = load_exchange_wallets("eth")
        gold_wallet_risks = compute_wallet_risk(
            wallet_edges,
            labels,
            as_of_date="2026-11-16",
            computed_at_ts_us=gold_computed_us,
            exchange_wallets_set=frozenset(ex_map.keys()),
        )
        dq_daily = aggregate_data_quality_daily(
            "2026-11-16",
            dlq_records=dlq_records,
            trade_records=canonical_trades,
            onchain_records=canonical_transfers,
            computed_at_ts_us=gold_computed_us,
        )

        fake_redis = _InMemoryRedis()
        fake_mongo = _InMemoryMongoDB()
        r_base = export_baselines_to_redis(gold_baselines, fake_redis)
        r_ex = export_exchange_wallets_to_redis(ex_map, fake_redis)
        r_risk = export_wallet_risk_to_redis(gold_wallet_risks, fake_redis)
        m_risk = export_wallet_risk_to_mongo(gold_wallet_risks, fake_mongo["wallet_risk"])

        # Roundtrip verification: R3 RedisBaselineReader + lookup_wallets
        reader = RedisBaselineReader(fake_redis.get, BaselineSettings(min_windows=1), redis_errors=())
        assert redis_baseline_key("PEPE-USDT", "binance", 7) in fake_redis.data
        assert reader.lookup(
            {"symbol": "PEPE-USDT", "exchange": "binance", "window_start_ts_us": win_start + 86400 * US_PER_SECOND}
        ).status in ("hit", "insufficient_samples")
        inflow_ex, inflow_status = lookup_wallets(
            confirmed_transfer | {"chain": "eth"},
            fake_redis.get,
            decision_ts_us=gold_computed_us,
            max_age_days=3,
            min_risk=0.7,
        )
        assert inflow_ex == "binance" and inflow_status == "eligible"

        live_sink = MongoSinkProcessor(fake_mongo, mode="live")
        assert live_sink.process_message("alerts.v1", json.dumps(alert)) == "ok"
        assert live_sink.process_message("alerts.v1", json.dumps(alert)) == "duplicate"
        assert live_sink.process_message("features.symbol_1m.v1", json.dumps(feat)) == "ok"
        replay_sink = MongoSinkProcessor(fake_mongo, mode="replay")
        replay_alert = alert | {"replay_run_id": "demo-replay-1"}
        assert replay_sink.process_message("replay.alerts.v1", json.dumps(replay_alert)) == "ok"

        print(
            f"GoldFeatures={len(gold_features)}, GoldBaselines={len(gold_baselines)}, "
            f"GoldPumps={len(gold_pumps)}, WalletRisks={len(gold_wallet_risks)}, "
            f"DataQualityRows={len(dq_daily)}, RedisKeys={r_base + r_ex + r_risk}, "
            f"MongoWalletRisk={m_risk}, MongoAlerts={len(fake_mongo['alerts'].docs)}, "
            f"MongoCases={len(fake_mongo['cases'].docs)}, ReplayAlerts={len(fake_mongo['alerts_replay'].docs)}"
        )

        return {
            "canonical_trades": len(canonical_trades),
            "canonical_transfers": len(canonical_transfers),
            "dlq_records": len(dlq_records),
            "archived_objects": len(archived_files),
            "labels": len(labels),
            "alert": alert,
            "gold_features": len(gold_features),
            "gold_baselines": len(gold_baselines),
            "gold_pumps": len(gold_pumps),
            "gold_wallet_risks": len(gold_wallet_risks),
            "data_quality_rows": len(dq_daily),
            "mongo_alerts": len(fake_mongo["alerts"].docs),
            "mongo_cases": len(fake_mongo["cases"].docs),
            "mongo_replay_alerts": len(fake_mongo["alerts_replay"].docs),
        }
    finally:
        if tmp_ctx is not None:
            tmp_ctx.cleanup()


def main(argv: list[str] | None = None) -> int:
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8")
    parser = argparse.ArgumentParser(description="Run CryptoGuard unified offline end-to-end demo")
    parser.add_argument("--keep-dir", default=None, help="Keep Bronze outputs in this directory")
    args = parser.parse_args(argv)
    run_demo(keep_dir=args.keep_dir)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
