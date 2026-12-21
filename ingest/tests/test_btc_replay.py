import io
from zipfile import ZipFile

import pytest

from cryptoguard_common.config import load_config
from cryptoguard_common.contracts import validate
from cryptoguard_common.replay_fx import MINUTE_US, btc_notional
from cryptoguard_common.timeutil import iso_to_us
from replay.binance_vision import load_btc_closes, main, to_canonical

MIDNIGHT = iso_to_us("2020-11-03T00:00:00Z")


def test_previous_close_only_and_no_changes_to_default_or_stablecoin():
    rates = {MIDNIGHT - MINUTE_US: 13000.0, MIDNIGHT: 25000.0}
    for stamp in [MIDNIGHT // 1000, MIDNIGHT + MINUTE_US - 1]:
        row = ["1", "0.00001", "1000", "0.01", str(stamp), "false", "true"]
        for native, closes, expected in [
            ("GTOBTC", None, None),
            ("GTOBTC", rates, 130.0),
            ("GTOBTC", {MIDNIGHT: 25000.0}, None),
            ("BTCUSDT", rates, 0.01),
        ]:
            (trade,) = to_canonical(iter([row]), native, "test", btc_closes=closes)
            validate(trade, "canonical_trade.v1")
            assert trade["quote_qty_usd"] == expected
            assert trade["quote_qty"] == 0.01
            assert trade["native_symbol"] == native
    assert btc_notional(1, MIDNIGHT + 2 * MINUTE_US, rates) is None


@pytest.mark.parametrize("bad", ["0", "-1", "nan", "inf"])
def test_bad_bronze_close_is_rejected(bad):
    class S3:
        def get_object(self, **kwargs):
            assert kwargs["Key"].endswith("klines_1m/BTCUSDT/2020-11-02.zip")
            buf = io.BytesIO()
            with ZipFile(buf, "w") as archive:
                archive.writestr("bad.csv", f"{MIDNIGHT - MINUTE_US},1,2,3,{bad},1")
            buf.seek(0)
            return {"Body": buf}

    with pytest.raises(ValueError, match="Invalid or duplicate rate"):
        load_btc_closes(load_config(), ["2020-11-03"], s3_client=S3())


@pytest.mark.parametrize("native", ["UNMAPPEDBTC", "BTCUSDT"])
def test_reject_unmapped_or_wrong_quote_before_io(native, tmp_path):
    with pytest.raises(SystemExit):
        main(
            [
                "--symbol",
                native,
                "--btc-usd",
                "--date",
                "2020-11-03",
                "--manifest-out",
                str(tmp_path / "unused"),
                "--local-dir",
                str(tmp_path),
            ]
        )
