import json

from cryptoguard_common.contracts import validate
from detector.baseline import OnlineBaseline
from detector.engine import DetectorEngine
from detector.enrich import InMemoryNewsLookup, InMemoryWalletRiskLookup, RiskyInflow
from detector.eth_inflow_tracker import EthInflowTracker
from detector.rules import CrossVenueRule, evaluate_wash_trading
from detector.spoofing import SpoofingDetector
from detector.windows import compute_micro_stats

T0 = 1_794_812_400_000_000


def _trade(
    tid: int,
    ts_us: int,
    price: float,
    qty: float,
    *,
    side: str = "buy",
    exchange: str = "binance",
    symbol: str = "PEPE-USDT",
    replay_run_id: str | None = None,
) -> dict:
    return {
        "schema_version": "1.0",
        "event_id": f"{exchange}:{symbol.replace('-', '')}:{tid}",
        "exchange": exchange,
        "symbol": symbol,
        "base": symbol.split("-")[0],
        "quote": symbol.split("-")[1],
        "native_symbol": symbol.replace("-", ""),
        "trade_id": str(tid),
        "price": price,
        "qty": qty,
        "quote_qty": price * qty,
        "quote_qty_usd": price * qty,
        "taker_side": side,
        "event_ts_us": ts_us,
        "ingest_ts_us": ts_us + 10_000,
        "replay_run_id": replay_run_id,
    }


def test_detector_engine_pump_dump_and_enrichment():
    inflows = {
        "binance": [RiskyInflow(address="0xbad", usd=25_000.0, risk=0.9, ts_us=T0 + 6 * 60_000_000)]
    }
    engine = DetectorEngine(
        baseline_provider=OnlineBaseline(min_windows=5),
        wallet_lookup=InMemoryWalletRiskLookup(inflows_by_exchange=inflows),
        news_lookup=InMemoryNewsLookup(active_assets=set()),
        enable_wash_rule=False,
        enable_cross_venue_rule=False,
    )

    # 5 baseline minutes of calm trading
    tid = 1
    for m in range(5):
        base_ts = T0 + m * 60_000_000
        for i in range(10):
            engine.process_trade(_trade(tid, base_ts + i * 5_000_000, 1.0, 10.0, side="buy" if i % 2 == 0 else "sell", replay_run_id="r1"))
            tid += 1

    # Minute 5: volume spike + price spike + >75% taker buys (triggers window 5 after watermark)
    alerts = []
    pump_ts = T0 + 5 * 60_000_000
    for i in range(25):
        p = 1.0 + 0.01 * i
        out = engine.process_trade(_trade(tid, pump_ts + i * 2_000_000, p, 200.0, side="buy", replay_run_id="r1"))
        alerts.extend(pl for k, pl in out if k == "alert")
        tid += 1

    # Minute 6: sharp dump + closes minute 5 window
    dump_ts = T0 + 6 * 60_000_000
    for i in range(25):
        p = 1.24 - 0.01 * i
        out = engine.process_trade(_trade(tid, dump_ts + i * 2_000_000, p, 150.0, side="sell", replay_run_id="r1"))
        alerts.extend(pl for k, pl in out if k == "alert")
        tid += 1

    for _, pl in engine.flush_all():
        if "alert_id" in pl:
            alerts.append(pl)

    pump_alerts = [a for a in alerts if a["alert_type"] == "PUMP_SUSPECTED"]
    dump_alerts = [a for a in alerts if a["alert_type"] == "DUMP_PHASE"]
    assert pump_alerts
    assert dump_alerts
    for a in alerts:
        validate(a, "alert.v1")
    codes = {r["code"] for r in pump_alerts[0]["reasons"]}
    assert "NO_NEWS" in codes
    assert "RISKY_INFLOW_TO_EXCHANGE" in codes


def test_wash_trading_cross_venue_and_spoofing():
    # Wash trading
    trades = [_trade(i, T0 + i * 1_000_000, 10.0, 5.0, side="buy" if i % 2 == 0 else "sell") for i in range(20)]
    micro = compute_micro_stats(trades)
    assert micro.qty_entropy == 0.0
    feats = {
        "symbol": "ABC-USDT",
        "exchange": "binance",
        "window_seconds": 60,
        "window_start_ts_us": T0,
        "window_end_ts_us": T0 + 60_000_000,
        "trade_count": 20,
        "price_change_pct": 0.1,
        "volume_z": 7.0,
    }
    wh = evaluate_wash_trading(
        feats,
        qty_entropy=micro.qty_entropy,
        interval_cv=micro.interval_cv,
        buy_sell_alternation=micro.buy_sell_alternation,
    )
    assert wh is not None and wh.alert_type == "WASH_TRADING_SUSPECTED"

    # Cross venue
    cv = CrossVenueRule(price_divergence_pct_pts=10.0)
    cv.record_window({"symbol": "ABC-USDT", "exchange": "binance", "window_start_ts_us": T0, "window_seconds": 60, "price_change_pct": 25.0, "volume_usd": 10000.0, "volume_z": 6.0})
    cv.record_window({"symbol": "ABC-USDT", "exchange": "okx", "window_start_ts_us": T0, "window_seconds": 60, "price_change_pct": 1.0, "volume_usd": 1000.0, "volume_z": 0.5})
    hits = cv.evaluate_window_group("ABC-USDT", T0, 60)
    assert len(hits) == 1 and hits[0][0]["exchange"] == "binance"

    # Spoofing
    sp = SpoofingDetector(wall_usd_threshold=50_000.0, max_lifetime_us=10_000_000)
    assert sp.process_depth_snapshot("binance", "BTC-USDT", T0, bids=[[100.0, 1000.0]], asks=[]) == []
    sp_alerts = sp.process_depth_snapshot("binance", "BTC-USDT", T0 + 2_000_000, bids=[[100.0, 10.0]], asks=[], recent_traded_usd=500.0)
    assert len(sp_alerts) == 1
    validate(sp_alerts[0], "alert.v1")


def test_eth_inflow_tracker_reorg():
    class FakeRedis:
        def __init__(self):
            self.hashes = {"wallet_risk:0xbad": {"risk_score": "0.9"}}
            self.zsets = {}

        def hget(self, key, field):
            return self.hashes.get(key, {}).get(field)

        def zadd(self, key, mapping):
            self.zsets.setdefault(key, {}).update(mapping)

        def zremrangebyscore(self, key, min_s, max_s):
            pass

        def zrange(self, key, start, end):
            return list(self.zsets.get(key, {}).keys())

        def zrem(self, key, member):
            self.zsets.get(key, {}).pop(member, None)

    r = FakeRedis()
    tracker = EthInflowTracker({"0xexch": "binance"}, r)
    ex = tracker.process_transfer(
        {"from_address": "0xbad", "to_address": "0xexch", "amount_usd": 5000.0, "tx_hash": "0x123", "block_ts_us": T0}
    )
    assert ex == "binance" and len(r.zsets["inflow:risky:binance"]) == 1
    tracker.process_transfer({"from_address": "0xbad", "to_address": "0xexch", "tx_hash": "0x123", "status": "reorged"})
    assert len(r.zsets["inflow:risky:binance"]) == 0
