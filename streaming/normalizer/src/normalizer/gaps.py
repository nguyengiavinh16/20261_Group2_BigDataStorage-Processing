"""Sequence gap trackers for trade IDs and RawEnvelope per-connection seq (ING-09, O7)."""


class TradeGapTracker:
    """Tracks monotonic numeric `trade_id` values per (exchange, native_symbol)."""

    def __init__(self) -> None:
        self._last_id: dict[tuple[str, str], int] = {}

    @staticmethod
    def _to_numeric_id(trade_id: str | int) -> int | None:
        if isinstance(trade_id, bool):
            return None
        if isinstance(trade_id, int):
            return trade_id
        s = str(trade_id).strip()
        return int(s) if s.isdigit() else None

    def observe(
        self, exchange: str, native_symbol: str, trade_id: str | int, *, step: int = 1
    ) -> int:
        """Record `trade_id` (covering `step` underlying trades) and return missing gap count."""
        tid = self._to_numeric_id(trade_id)
        if tid is None:
            return 0
        expected_step = max(1, int(step))
        key = (exchange.strip().lower(), native_symbol.strip().upper())
        prev = self._last_id.get(key)
        if prev is None:
            self._last_id[key] = tid
            return 0
        if tid > prev + expected_step:
            gap = tid - prev - expected_step
            self._last_id[key] = tid
            return gap
        if tid > prev:
            self._last_id[key] = tid
        return 0

    def last_seen(self, exchange: str, native_symbol: str) -> int | None:
        return self._last_id.get((exchange.strip().lower(), native_symbol.strip().upper()))


class EnvelopeSeqGapTracker:
    """Tracks RawEnvelope `seq` per (source, conn_id, stream_key) to detect collector-to-Kafka loss."""

    def __init__(self) -> None:
        self._last_seq: dict[tuple[str, str, str], int] = {}

    def observe(self, source: str, conn_id: str, seq: int, stream_key: str | None = None) -> int:
        key = (source.strip().lower(), conn_id, (stream_key or "").strip().upper())
        prev = self._last_seq.get(key)
        if prev is None:
            self._last_seq[key] = seq
            return 0
        if seq > prev + 1:
            gap = seq - prev - 1
            self._last_seq[key] = seq
            return gap
        if seq > prev:
            self._last_seq[key] = seq
        return 0
