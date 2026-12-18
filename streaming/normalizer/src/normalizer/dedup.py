"""Bounded TTL deduplication set using microsecond timestamps."""

from collections import OrderedDict

from cryptoguard_common.timeutil import now_us


class TtlDedupSet:
    """Bounded TTL set for deduplicating `event_id` keys."""

    def __init__(self, ttl_us: int = 600_000_000, max_size: int = 500_000) -> None:
        if ttl_us <= 0:
            raise ValueError("ttl_us must be positive")
        if max_size <= 0:
            raise ValueError("max_size must be positive")
        self.ttl_us = ttl_us
        self.max_size = max_size
        self._store: OrderedDict[str, int] = OrderedDict()

    def __len__(self) -> int:
        return len(self._store)

    def evict_expired(self, current_us: int | None = None) -> int:
        now = current_us if current_us is not None else now_us()
        removed = 0
        while self._store:
            _, expiry_us = next(iter(self._store.items()))
            if expiry_us <= now:
                self._store.popitem(last=False)
                removed += 1
            else:
                break
        return removed

    def is_duplicate(self, key: str, current_us: int | None = None) -> bool:
        """Return True if `key` is active; otherwise record it with refreshed TTL."""
        now = current_us if current_us is not None else now_us()
        self.evict_expired(now)

        existing = self._store.get(key)
        if existing is not None and existing > now:
            return True

        self._store[key] = now + self.ttl_us
        self._store.move_to_end(key)
        while len(self._store) > self.max_size:
            self._store.popitem(last=False)
        return False

    def remove(self, key: str) -> bool:
        """Remove `key` from the dedup set if present. Returns True when removed."""
        return self._store.pop(key, None) is not None
