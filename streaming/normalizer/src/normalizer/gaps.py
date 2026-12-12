"""Trade sequence gap tracker per (exchange, native_symbol) for Data Quality O7."""


class TradeGapTracker:
    """Tracks monotonic numeric `trade_id` values and reports missing sequence gaps."""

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

    def observe(self, exchange: str, native_symbol: str, trade_id: str | int) -> int:
        """Record `trade_id` and return gap count (>0 if jumped ahead; 0 if contiguous or late)."""
        tid = self._to_numeric_id(trade_id)
        if tid is None:
            return 0
        key = (exchange.strip().lower(), native_symbol.strip().upper())
        prev = self._last_id.get(key)
        if prev is None:
            self._last_id[key] = tid
            return 0
        if tid > prev + 1:
            gap = tid - prev - 1
            self._last_id[key] = tid
            return gap
        if tid > prev:
            self._last_id[key] = tid
        return 0

    def last_seen(self, exchange: str, native_symbol: str) -> int | None:
        return self._last_id.get((exchange.strip().lower(), native_symbol.strip().upper()))
