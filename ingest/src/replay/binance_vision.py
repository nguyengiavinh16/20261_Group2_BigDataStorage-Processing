"""Replay data.binance.vision trades into replay.canonical.trades.v1 (ING-07)."""

from __future__ import annotations

import csv
import io
import zipfile
from collections.abc import Iterator

from cryptoguard_common.binance_vision import trade_row_to_canonical
from cryptoguard_common.timeutil import now_us
from replay.replay_binance_vision import main as _replay_main


def iter_zip_rows(zip_bytes: bytes) -> Iterator[list[str]]:
    """Yield CSV rows from a binance.vision daily zip (one CSV inside, no header)."""
    with zipfile.ZipFile(io.BytesIO(zip_bytes)) as zf:
        name = zf.namelist()[0]
        with zf.open(name) as fh:
            for row in csv.reader(io.TextIOWrapper(fh, encoding="utf-8")):
                if row and row[0].strip().isdigit():
                    yield row


def to_canonical(rows: Iterator[list[str]], native_symbol: str, run_id: str) -> Iterator[dict]:
    for row in rows:
        yield trade_row_to_canonical(
            row, native_symbol, ingest_ts_us=now_us(), replay_run_id=run_id
        )


def main() -> None:
    _replay_main()


if __name__ == "__main__":
    main()
