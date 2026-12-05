"""Baseline volume statistics (Redis 7-day lookup + online EWMA fallback) for detector."""

from __future__ import annotations

import json
import math
import time
from abc import ABC, abstractmethod
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any

from cryptoguard_common.config import load_config
from cryptoguard_common.features import volume_zscore
from cryptoguard_common.log import get_logger

log = get_logger("detector.baseline")


def hour_of_day_utc(ts_us: int) -> int:
    return datetime.fromtimestamp(ts_us / 1_000_000.0, tz=timezone.utc).hour


def hour_of_week_utc(ts_us: int) -> int:
    dt = datetime.fromtimestamp(ts_us / 1_000_000.0, tz=timezone.utc)
    return dt.weekday() * 24 + dt.hour


@dataclass(frozen=True)
class BaselineStats:
    mean_usd: float
    std_usd: float
    n: int
    source: str  # "redis" | "online" | "cold_start"


class BaselineProvider(ABC):
    @abstractmethod
    def get_baseline(
        self, exchange: str, symbol: str, window_start_ts_us: int, window_seconds: int = 60
    ) -> BaselineStats | None:
        ...

    def observe(
        self, exchange: str, symbol: str, window_seconds: int, volume_usd: float
    ) -> None:
        return None

    def evaluate_and_update(self, features: dict[str, Any]) -> BaselineStats:
        vol = features.get("volume_usd")
        stats = self.get_baseline(
            exchange=features["exchange"],
            symbol=features["symbol"],
            window_start_ts_us=features["window_start_ts_us"],
            window_seconds=features.get("window_seconds", 60),
        )
        if stats is None or vol is None:
            features["baseline_volume_usd"] = None if stats is None else round(stats.mean_usd, 4)
            features["volume_z"] = None
            result = BaselineStats(0.0, 0.0, 0, "cold_start") if stats is None else stats
        else:
            z = volume_zscore(float(vol), stats.mean_usd, stats.std_usd)
            features["baseline_volume_usd"] = round(stats.mean_usd, 4)
            features["volume_z"] = round(z, 4) if z is not None else None
            result = stats

        if vol is not None and float(vol) > 0.0:
            self.observe(
                features["exchange"],
                features["symbol"],
                features.get("window_seconds", 60),
                float(vol),
            )
        return result


class RedisBaseline(BaselineProvider):
    """Read `baseline:<symbol>:<exchange>:<hour>` (or `<hour_of_week>`) from Redis with TTL cache."""

    def __init__(self, redis_client: Any | None = None, cache_ttl_s: float = 300.0) -> None:
        self._client = redis_client
        self._cache_ttl_s = cache_ttl_s
        self._cache: dict[str, tuple[float, BaselineStats | None]] = {}

    def _get_client(self) -> Any | None:
        if self._client is not None:
            return self._client
        try:
            import redis  # type: ignore[import-untyped]

            url = load_config().get("redis", {}).get("url", "redis://localhost:30379/0")
            self._client = redis.Redis.from_url(url, decode_responses=True, socket_timeout=1.5)
        except Exception:  # noqa: BLE001
            self._client = None
        return self._client

    def get_baseline(
        self, exchange: str, symbol: str, window_start_ts_us: int, window_seconds: int = 60
    ) -> BaselineStats | None:
        hod = hour_of_day_utc(window_start_ts_us)
        how = hour_of_week_utc(window_start_ts_us)
        keys = [
            f"baseline:{symbol}:{exchange}:{hod}",
            f"baseline:{exchange}:{symbol}:{how}",
        ]
        now = time.monotonic()
        for key in keys:
            cached = self._cache.get(key)
            if cached and cached[0] > now:
                if cached[1] is not None:
                    return cached[1]
                continue
            client = self._get_client()
            if client is None:
                return None
            try:
                raw = client.get(key)
                if raw:
                    data = json.loads(raw)
                    stats = BaselineStats(
                        mean_usd=float(data["mean_usd"]),
                        std_usd=float(data["std_usd"]),
                        n=int(data.get("n", 1)),
                        source="redis",
                    )
                    self._cache[key] = (now + self._cache_ttl_s, stats)
                    return stats
                self._cache[key] = (now + 30.0, None)
            except Exception:  # noqa: BLE001
                return None
        return None


class OnlineBaseline(BaselineProvider):
    """Streaming EWMA baseline fallback when Redis baseline is missing."""

    def __init__(self, alpha: float = 0.2, min_windows: int = 5) -> None:
        self.alpha = float(alpha)
        self.min_windows = max(1, int(min_windows))
        self._state: dict[tuple[str, str, int], list[float]] = {}  # [n, mean, var]

    def get_baseline(
        self, exchange: str, symbol: str, window_start_ts_us: int, window_seconds: int = 60
    ) -> BaselineStats | None:
        entry = self._state.get((exchange, symbol, window_seconds))
        if not entry or entry[0] < self.min_windows:
            return None
        return BaselineStats(
            mean_usd=entry[1],
            std_usd=math.sqrt(max(0.0, entry[2])),
            n=int(entry[0]),
            source="online",
        )

    def observe(self, exchange: str, symbol: str, window_seconds: int, volume_usd: float) -> None:
        key = (exchange, symbol, window_seconds)
        entry = self._state.get(key)
        if entry is None:
            self._state[key] = [1.0, volume_usd, 0.0]
            return
        n, mean, var = entry
        if n < self.min_windows:
            n_new = n + 1.0
            delta = volume_usd - mean
            mean_new = mean + delta / n_new
            var_new = ((n - 1.0) * var + delta * (volume_usd - mean_new)) / max(1.0, n_new - 1.0)
            self._state[key] = [n_new, mean_new, max(0.0, var_new)]
        else:
            diff = volume_usd - mean
            incr = self.alpha * diff
            mean_new = mean + incr
            var_new = (1.0 - self.alpha) * (var + diff * incr)
            self._state[key] = [n + 1.0, mean_new, max(0.0, var_new)]


class CombinedBaselineProvider(BaselineProvider):
    """Prefer Redis 7-day baseline; fall back to online EWMA on cold start or outage."""

    def __init__(
        self,
        redis_baseline: RedisBaseline | None = None,
        online_baseline: OnlineBaseline | None = None,
    ) -> None:
        self.redis = redis_baseline or RedisBaseline()
        self.online = online_baseline or OnlineBaseline()

    def get_baseline(
        self, exchange: str, symbol: str, window_start_ts_us: int, window_seconds: int = 60
    ) -> BaselineStats | None:
        stats = self.redis.get_baseline(exchange, symbol, window_start_ts_us, window_seconds)
        if stats is not None:
            return stats
        return self.online.get_baseline(exchange, symbol, window_start_ts_us, window_seconds)

    def observe(self, exchange: str, symbol: str, window_seconds: int, volume_usd: float) -> None:
        self.online.observe(exchange, symbol, window_seconds, volume_usd)
