"""TTL-bounded deduplication set keyed by event_id."""

from __future__ import annotations

from collections import OrderedDict

from cryptoguard_common.timeutil import now_us


class TtlDedupSet:
    """In-memory TTL + LRU-bounded deduplication set (default 10 minutes)."""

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

    def is_duplicate(self, event_id: str, current_us: int | None = None) -> bool:
        now = current_us if current_us is not None else now_us()
        self.evict_expired(now)

        existing_expiry = self._store.get(event_id)
        if existing_expiry is not None and existing_expiry > now:
            return True

        self._store[event_id] = now + self.ttl_us
        self._store.move_to_end(event_id)
        while len(self._store) > self.max_size:
            self._store.popitem(last=False)
        return False
