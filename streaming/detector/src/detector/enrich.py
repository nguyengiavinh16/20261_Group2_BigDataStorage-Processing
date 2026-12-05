"""On-chain risky inflow, GDELT news context, and ML model enrichment for detector."""

from __future__ import annotations

import json
import time
from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from typing import Any

from cryptoguard_common.config import load_config
from cryptoguard_common.log import get_logger
from detector.rules import RuleHit

log = get_logger("detector.enrich")

MODEL_FEATURE_COLUMNS: tuple[str, ...] = (
    "volume_z",
    "price_change_pct",
    "taker_buy_ratio",
    "trade_count",
    "volume_usd",
    "qty_entropy",
)


@dataclass(frozen=True)
class WalletRiskInfo:
    address: str
    score: float
    hops: int | None = None
    nearest_bad: str | None = None
    path: list[str] = field(default_factory=list)
    sources: str | None = None


@dataclass(frozen=True)
class RiskyInflow:
    address: str
    usd: float
    risk: float
    ts_us: int


class WalletRiskLookup(ABC):
    @abstractmethod
    def get_wallet_risk(self, address: str) -> WalletRiskInfo | None:
        ...

    @abstractmethod
    def recent_risky_inflows(
        self, exchange: str, since_us: int, until_us: int | None = None, min_risk: float = 0.5
    ) -> list[RiskyInflow]:
        ...


class InMemoryWalletRiskLookup(WalletRiskLookup):
    def __init__(
        self,
        wallets: dict[str, WalletRiskInfo] | None = None,
        inflows_by_exchange: dict[str, list[RiskyInflow]] | None = None,
    ) -> None:
        self._wallets = {k.lower(): v for k, v in (wallets or {}).items()}
        self._inflows = {k: list(v) for k, v in (inflows_by_exchange or {}).items()}

    def get_wallet_risk(self, address: str) -> WalletRiskInfo | None:
        return self._wallets.get(address.strip().lower())

    def recent_risky_inflows(
        self, exchange: str, since_us: int, until_us: int | None = None, min_risk: float = 0.5
    ) -> list[RiskyInflow]:
        items = self._inflows.get(exchange, [])
        upper = float("inf") if until_us is None else float(until_us)
        return [i for i in items if since_us <= i.ts_us <= upper and i.risk >= min_risk]


class RedisWalletRiskLookup(WalletRiskLookup):
    """Read `wallet_risk:<address>` and `inflow:risky:<exchange>` from Redis with circuit breaker."""

    def __init__(self, redis_client: Any | None = None, cooldown_s: float = 30.0) -> None:
        self._client = redis_client
        self._cooldown_s = cooldown_s
        self._disabled_until = 0.0

    def _get_client(self) -> Any | None:
        if time.monotonic() < self._disabled_until:
            return None
        if self._client is not None:
            return self._client
        try:
            import redis  # type: ignore[import-untyped]

            url = load_config().get("redis", {}).get("url", "redis://localhost:30379/0")
            self._client = redis.Redis.from_url(url, decode_responses=True, socket_timeout=1.5)
        except Exception:  # noqa: BLE001
            self._disabled_until = time.monotonic() + self._cooldown_s
            return None
        return self._client

    def get_wallet_risk(self, address: str) -> WalletRiskInfo | None:
        client = self._get_client()
        if client is None:
            return None
        try:
            raw = client.hgetall(f"wallet_risk:{address.strip().lower()}")
            if not raw:
                return None
            return WalletRiskInfo(
                address=address.strip().lower(),
                score=float(raw.get("risk_score", raw.get("score", 0.0))),
                hops=int(raw["hops"]) if raw.get("hops") is not None else None,
                nearest_bad=raw.get("nearest_bad"),
            )
        except Exception:  # noqa: BLE001
            self._disabled_until = time.monotonic() + self._cooldown_s
            return None

    def recent_risky_inflows(
        self, exchange: str, since_us: int, until_us: int | None = None, min_risk: float = 0.5
    ) -> list[RiskyInflow]:
        client = self._get_client()
        if client is None:
            return []
        try:
            max_score = "+inf" if until_us is None else str(until_us)
            entries = client.zrangebyscore(
                f"inflow:risky:{exchange}", min=str(since_us), max=max_score, withscores=True
            )
            out: list[RiskyInflow] = []
            for raw_member, score in entries:
                obj = json.loads(raw_member)
                risk = float(obj.get("risk", 0.0))
                if risk >= min_risk:
                    out.append(
                        RiskyInflow(
                            address=str(obj.get("address", "")),
                            usd=float(obj.get("usd", 0.0)),
                            risk=risk,
                            ts_us=int(score),
                        )
                    )
            return out
        except Exception:  # noqa: BLE001
            self._disabled_until = time.monotonic() + self._cooldown_s
            return []


class NewsLookup(ABC):
    @abstractmethod
    def has_recent_news(self, base_asset: str, as_of_us: int | None = None) -> bool | None:
        ...


class InMemoryNewsLookup(NewsLookup):
    def __init__(self, active_assets: set[str] | None = None) -> None:
        self._assets = {a.upper() for a in (active_assets or set())}

    def has_recent_news(self, base_asset: str, as_of_us: int | None = None) -> bool | None:
        return base_asset.strip().upper() in self._assets


class RedisNewsLookup(NewsLookup):
    def __init__(self, redis_client: Any | None = None) -> None:
        self._client = redis_client

    def _get_client(self) -> Any | None:
        if self._client is not None:
            return self._client
        try:
            import redis  # type: ignore[import-untyped]

            url = load_config().get("redis", {}).get("url", "redis://localhost:30379/0")
            self._client = redis.Redis.from_url(url, decode_responses=True, socket_timeout=1.5)
        except Exception:  # noqa: BLE001
            return None
        return self._client

    def has_recent_news(self, base_asset: str, as_of_us: int | None = None) -> bool | None:
        client = self._get_client()
        if client is None:
            return None
        try:
            raw = client.get(f"news:gdelt:{base_asset.strip().upper()}")
            if raw is None:
                return False
            data = json.loads(raw)
            return int(data.get("article_count", 0)) > 0
        except Exception:  # noqa: BLE001
            return None


class ModelScorer:
    """Lazy-loading ML model scorer with Redis hot-reload pointer `model:pump:current`."""

    def __init__(self, standalone_threshold: float = 0.9, refresh_seconds: float = 60.0) -> None:
        self.standalone_threshold = float(standalone_threshold)
        self.refresh_seconds = float(refresh_seconds)
        self._last_check = 0.0
        self._model_uri: str | None = None
        self._model: Any = None

    def _maybe_reload(self) -> None:
        now = time.monotonic()
        if now - self._last_check < self.refresh_seconds:
            return
        self._last_check = now
        try:
            import mlflow.pyfunc  # type: ignore[import-untyped]
            import redis  # type: ignore[import-untyped]

            cfg = load_config()
            r = redis.Redis.from_url(cfg["redis"]["url"], decode_responses=True, socket_timeout=1.5)
            uri = r.get("model:pump:current")
            if uri and uri != self._model_uri:
                mlflow.set_tracking_uri(cfg["mlflow"]["tracking_uri"])
                self._model = mlflow.pyfunc.load_model(uri)
                self._model_uri = uri
        except Exception:  # noqa: BLE001
            return None

    def score(self, features: dict[str, Any], qty_entropy: float = 0.0) -> tuple[float, str] | None:
        self._maybe_reload()
        if self._model is None or self._model_uri is None:
            return None
        try:
            import pandas as pd

            row = {
                "volume_z": float(features.get("volume_z") or 0.0),
                "price_change_pct": float(features.get("price_change_pct") or 0.0),
                "taker_buy_ratio": float(features.get("taker_buy_ratio") or 0.5),
                "trade_count": float(features.get("trade_count") or 0),
                "volume_usd": float(features.get("volume_usd") or 0.0),
                "qty_entropy": float(qty_entropy),
            }
            df = pd.DataFrame([row], columns=list(MODEL_FEATURE_COLUMNS))
            pred = self._model.predict(df)
            prob = float(pred[0]) if hasattr(pred, "__len__") else float(pred)
            return max(0.0, min(1.0, prob)), self._model_uri.removeprefix("models:/")
        except Exception:  # noqa: BLE001
            return None


def enrich_hit_with_inflow(
    hit: RuleHit,
    features: dict[str, Any],
    wallet_lookup: WalletRiskLookup | None,
    *,
    lookback_us: int = 30 * 60 * 1_000_000,
) -> RuleHit:
    """Attach RISKY_INFLOW_TO_EXCHANGE reason and boost risk_score if tainted funds hit the venue."""
    if wallet_lookup is None or features.get("exchange") == "ALL":
        return hit
    w_end = int(features["window_end_ts_us"])
    inflows = wallet_lookup.recent_risky_inflows(
        features["exchange"], since_us=w_end - lookback_us, until_us=w_end, min_risk=0.5
    )
    if not inflows:
        return hit
    total_usd = sum(i.usd for i in inflows)
    max_risk = max(i.risk for i in inflows)
    reasons = list(hit.reasons) + [
        {
            "code": "RISKY_INFLOW_TO_EXCHANGE",
            "value": round(total_usd, 2),
            "threshold": 0.5,
            "description": f"{len(inflows)} risky wallet deposit(s) into {features['exchange']} (max risk={max_risk:.2f})",
        }
    ]
    boosted = min(1.0, round(max(hit.risk_score, min(0.99, hit.risk_score + 0.1 * max_risk)), 4))
    return RuleHit(hit.alert_type, boosted, hit.rule_version, reasons)
