import json
from pathlib import Path

import pytest

from detector.job import _window_preview
from detector.multibranch import minute_inputs, v2_settings
from detector.replay_window import finish_minute, project_trade
from detector.validation import SourceRecord, ValidatedTrade
from detector.window_data import TradeWindow


@pytest.mark.parametrize("pipeline", ["v1", "v2"])
def test_replay_projection_matches_full_window(pipeline):
    cfg = {
        "pipeline": pipeline,
        "v2": {"cross": True, "wash": True, "peak": True, "preset": "e10"},
        "pump_rule": {"price_change_pct_min": 10},
    }
    v2 = v2_settings(cfg)
    fixture = Path(__file__).with_name("fixtures") / "pump_dump_trades.jsonl"
    trades = [json.loads(line) for line in fixture.read_bytes().splitlines()[:2]]
    trades.append(
        trades[0]
        | {
            "trade_id": "99",
            "event_id": "binance:BTCUSDT:99",
            "quote_qty_usd": None,
            "taker_side": "unknown",
        }
    )
    trades.reverse()
    start = trades[0]["event_ts_us"] // 60_000_000 * 60_000_000
    end = start + 60_000_000
    window = TradeWindow("BTC-USDT", trades[0]["replay_run_id"], start, end, tuple(trades), ())
    source = SourceRecord(b"BTC-USDT", b"raw data", "replay", 0, 1)
    compact = [project_trade(ValidatedTrade(row, source)) for row in trades]
    assert b"raw data" not in compact[0][1]
    result = finish_minute(compact[0][0], start, end, compact, end, v2)
    assert result.rows == tuple(minute_inputs(window, end, v2))
    assert json.loads(_window_preview(result)) == json.loads(_window_preview(window))
