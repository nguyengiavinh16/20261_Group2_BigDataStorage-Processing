"""Lazy MongoDB & Redis repository with FastAPI dependency injection support."""

from __future__ import annotations

import json
import re
from functools import lru_cache
from typing import Any

from cryptoguard_common.config import load_config
from cryptoguard_common.features import severity
from cryptoguard_common.paths import repo_root


def _strip_mongo_id(doc: dict[str, Any] | None) -> dict[str, Any] | None:
    if doc is None:
        return None
    return {k: v for k, v in doc.items() if k not in ("_id", "computed_at")}


class MongoRedisRepository:
    def __init__(
        self,
        mongo_uri: str | None = None,
        mongo_db: str | None = None,
        redis_url: str | None = None,
    ) -> None:
        cfg = load_config()
        self._mongo_uri = mongo_uri or cfg["mongo"]["uri"]
        self._mongo_db_name = mongo_db or cfg["mongo"]["db"]
        self._redis_url = redis_url or cfg["redis"]["url"]
        self._mongo_client: Any = None
        self._redis_client: Any = None

    def _db(self) -> Any:
        if self._mongo_client is None:
            from pymongo import MongoClient

            self._mongo_client = MongoClient(
                self._mongo_uri, serverSelectionTimeoutMS=2500, connectTimeoutMS=2500, socketTimeoutMS=4000
            )
        return self._mongo_client[self._mongo_db_name]

    def _redis(self) -> Any:
        if self._redis_client is None:
            import redis  # type: ignore[import-untyped]

            self._redis_client = redis.Redis.from_url(
                self._redis_url, decode_responses=True, socket_connect_timeout=2.0, socket_timeout=2.5
            )
        return self._redis_client

    def check_health(self) -> dict[str, Any]:
        mongo_ok, mongo_detail = False, "disconnected"
        redis_ok, redis_detail = False, "disconnected"
        current_model = None
        try:
            self._db().command("ping")
            mongo_ok, mongo_detail = True, "ok"
        except Exception as exc:  # noqa: BLE001
            mongo_detail = str(exc)
        try:
            self._redis().ping()
            current_model = self._redis().get("model:pump:current")
            redis_ok, redis_detail = True, "ok"
        except Exception as exc:  # noqa: BLE001
            redis_detail = str(exc)
        return {
            "mongo": {"ok": mongo_ok, "detail": mongo_detail},
            "redis": {"ok": redis_ok, "detail": redis_detail},
            "current_model": current_model,
        }

    def list_alerts(
        self,
        *,
        symbol: str | None = None,
        exchange: str | None = None,
        alert_type: str | None = None,
        min_risk: float = 0.0,
        from_ts_us: int | None = None,
        to_ts_us: int | None = None,
        limit: int = 50,
    ) -> list[dict[str, Any]]:
        query: dict[str, Any] = {}
        if symbol:
            query["symbol"] = {"$regex": re.escape(symbol.strip().upper()), "$options": "i"}
        if exchange:
            query["exchange"] = exchange.strip().lower()
        if alert_type:
            query["alert_type"] = alert_type.strip().upper()
        if min_risk > 0:
            query["risk_score"] = {"$gte": float(min_risk)}
        if from_ts_us is not None or to_ts_us is not None:
            ts_q: dict[str, Any] = {}
            if from_ts_us is not None:
                ts_q["$gte"] = int(from_ts_us)
            if to_ts_us is not None:
                ts_q["$lte"] = int(to_ts_us)
            query["detected_at_ts_us"] = ts_q
        cur = self._db()["alerts"].find(query).sort("detected_at_ts_us", -1).limit(limit)
        return [_strip_mongo_id(d) for d in cur if d is not None]  # type: ignore[misc]

    def get_alert(self, alert_id: str) -> dict[str, Any] | None:
        doc = self._db()["alerts"].find_one({"alert_id": alert_id})
        return _strip_mongo_id(doc)

    def list_cases(
        self, *, status: str | None = None, symbol: str | None = None, limit: int = 50
    ) -> list[dict[str, Any]]:
        query: dict[str, Any] = {}
        if status:
            query["status"] = status.strip().lower()
        if symbol:
            query["symbol"] = {"$regex": re.escape(symbol.strip().upper()), "$options": "i"}
        cur = self._db()["cases"].find(query).sort("last_alert_ts_us", -1).limit(limit)
        return [_strip_mongo_id(d) for d in cur if d is not None]  # type: ignore[misc]

    def get_case_detail(self, case_id: str, padding_minutes: int = 30) -> dict[str, Any] | None:
        case_doc = _strip_mongo_id(self._db()["cases"].find_one({"case_id": case_id}))
        if case_doc is None:
            return None
        alerts = [
            _strip_mongo_id(d)
            for d in self._db()["alerts"].find({"case_id": case_id}).sort("window_start_ts_us", 1)
        ]
        pad_us = padding_minutes * 60_000_000
        feat_cur = (
            self._db()["symbol_features_recent"]
            .find(
                {
                    "symbol": case_doc["symbol"],
                    "exchange": case_doc["exchange"],
                    "window_start_ts_us": {
                        "$gte": int(case_doc["first_alert_ts_us"]) - pad_us,
                        "$lte": int(case_doc["last_alert_ts_us"]) + pad_us,
                    },
                }
            )
            .sort("window_start_ts_us", 1)
        )
        return {"case": case_doc, "alerts": alerts, "features": [_strip_mongo_id(f) for f in feat_cur]}

    def update_case_status(self, case_id: str, status: str) -> dict[str, Any] | None:
        res = self._db()["cases"].find_one_and_update(
            {"case_id": case_id},
            {"$set": {"status": status}},
            return_document=True,
        )
        return _strip_mongo_id(res)

    def get_symbol_features(
        self,
        symbol: str,
        *,
        exchange: str = "ALL",
        from_ts_us: int | None = None,
        to_ts_us: int | None = None,
        limit: int = 60,
    ) -> dict[str, Any]:
        sym = symbol.strip().upper()
        ex = exchange.strip().lower() if exchange != "ALL" else "ALL"
        query: dict[str, Any] = {"symbol": sym}
        if ex != "ALL":
            query["exchange"] = ex
        if from_ts_us is not None or to_ts_us is not None:
            ts_q: dict[str, Any] = {}
            if from_ts_us is not None:
                ts_q["$gte"] = int(from_ts_us)
            if to_ts_us is not None:
                ts_q["$lte"] = int(to_ts_us)
            query["window_start_ts_us"] = ts_q
        items = [
            _strip_mongo_id(d)
            for d in self._db()["symbol_features_recent"]
            .find(query)
            .sort("window_start_ts_us", -1)
            .limit(limit)
        ]
        items.reverse()
        latest = items[-1] if items else None
        return {"symbol": sym, "exchange": ex, "latest": latest, "count": len(items), "items": items}

    def get_wallet_risk(self, address_lower: str) -> dict[str, Any] | None:
        try:
            h = self._redis().hgetall(f"wallet_risk:{address_lower}")
            if h:
                score = float(h.get("risk_score", h.get("score", 0.0)))
                return {
                    "address": address_lower,
                    "risk_score": score,
                    "status": "scored",
                    "severity": severity(score),
                    "hops_to_nearest_bad": int(h["hops"]) if h.get("hops") else None,
                    "nearest_bad_address": h.get("nearest_bad") or None,
                    "label_sources": json.loads(h["sources"]) if h.get("sources") else [],
                    "updated_at_ts_us": int(h["updated_at_ts_us"]) if h.get("updated_at_ts_us") else None,
                }
        except Exception:  # noqa: BLE001
            pass
        doc = self._db()["wallet_risk"].find_one({"address": address_lower})
        if doc:
            clean = _strip_mongo_id(doc) or {}
            clean.setdefault("status", "scored")
            clean.setdefault("severity", severity(float(clean.get("risk_score", 0.0))))
            return clean
        return None

    def get_wallet_subgraph(self, address_lower: str, max_hops: int = 2) -> dict[str, Any]:
        try:
            raw = self._redis().get(f"wallet_neighbors:{address_lower}")
            if raw:
                return json.loads(raw)
        except Exception:  # noqa: BLE001
            pass
        return {
            "center": address_lower,
            "nodes": [{"address": address_lower, "risk_score": 0.0, "role": "target", "hop_from_center": 0}],
            "edges": [],
            "related_wallets": [],
        }

    def list_dq_reports(
        self, *, source: str | None = None, date: str | None = None, limit: int = 100
    ) -> list[dict[str, Any]]:
        query: dict[str, Any] = {}
        if source:
            query["source"] = source.strip().lower()
        if date:
            query["date"] = date.strip()
        cur = self._db()["dq_reports"].find(query).sort("date", -1).limit(limit)
        return [_strip_mongo_id(d) for d in cur if d is not None]  # type: ignore[misc]

    def get_market_overview(self, limit: int = 20) -> dict[str, Any]:
        cur = self._db()["symbol_features_recent"].find({}).sort("window_start_ts_us", -1).limit(500)
        latest_by_pair: dict[tuple[str, str], dict[str, Any]] = {}
        for doc in cur:
            clean = _strip_mongo_id(doc) or {}
            k = (clean.get("exchange", ""), clean.get("symbol", ""))
            if k not in latest_by_pair:
                latest_by_pair[k] = clean
        rows = sorted(
            latest_by_pair.values(),
            key=lambda x: abs(float(x.get("volume_z") or 0.0)),
            reverse=True,
        )[:limit]
        return {"active_pairs": len(latest_by_pair), "top_anomalies": rows, "heatmap": rows}

    def get_cross_venue_comparison(self, limit: int = 20) -> list[dict[str, Any]]:
        overview = self.get_market_overview(limit=100)["top_anomalies"]
        by_sym: dict[str, list[dict[str, Any]]] = {}
        for r in overview:
            by_sym.setdefault(r.get("symbol", ""), []).append(r)
        out = []
        for sym, venues in list(by_sym.items())[:limit]:
            out.append({"symbol": sym, "venues": venues})
        return out

    def get_latest_evaluation_report(self) -> dict[str, Any]:
        doc = self._db()["eval_reports"].find_one({}, sort=[("generated_at", -1)])
        if doc:
            return _strip_mongo_id(doc) or {}
        path = repo_root() / "reports" / "evaluation_report.json"
        if path.exists():
            return json.loads(path.read_text(encoding="utf-8"))
        return {"generated_at": "", "detectors": []}


@lru_cache(maxsize=1)
def get_repo() -> MongoRedisRepository:
    return MongoRedisRepository()
