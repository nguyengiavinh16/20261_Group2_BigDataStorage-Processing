import io
import zipfile
from datetime import date, timedelta

from cg_batch.tools import pump_history

PUMP = 1_604_419_200_000_000  # 2020-11-03T16:00Z
DAY_MS = 86_400_000


def write_zip(path, *lines):
    path.parent.mkdir(parents=True, exist_ok=True)
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        zf.writestr("x.csv", "\n".join(lines) + "\n")
    path.write_bytes(buf.getvalue())


def test_symbol_rows_keeps_pump_and_control_days_with_a_past_only_baseline(tmp_path):
    for back in range(8):
        day, ms = date(2020, 11, 3) - timedelta(days=back), PUMP // 1000 - back * DAY_MS
        qty = 5000 if back == 0 else 100
        write_zip(
            tmp_path / "trades" / f"DLTBTC-trades-{day}.zip",
            f"{100 - back},0.00001,{qty},{qty * 1e-5},{ms},false,true",
        )
        write_zip(
            tmp_path / "klines_1m" / f"BTCUSDT-1m-{day}.zip",
            f"{ms},1,1,1,13500,1,{ms + 59_999},1,1,1,1,0",
        )
    rows, counts = pump_history.symbol_rows((tmp_path, "DLT-BTC", [PUMP], 7, 1))
    assert counts["trades"] == 8 and counts["usd_missing"] == 0
    assert [(PUMP - r["window_start_ts_us"]) // (DAY_MS * 1000) for r in rows] == [3, 2, 1, 0]
    # mean of 7 days x 60 minutes with one trade of 13.5 USD per day
    assert abs(rows[-1]["baseline_volume_usd"] - 13.5 / 60) < 1e-9
    assert rows[-1]["volume_z"] > rows[0]["volume_z"] > 0


def test_target_days_drop_control_days_with_a_thin_baseline():
    day = date(2020, 11, 3)
    have = {day - timedelta(days=i) for i in range(4)}
    assert pump_history.target_days(PUMP, have, 7) == {day}
