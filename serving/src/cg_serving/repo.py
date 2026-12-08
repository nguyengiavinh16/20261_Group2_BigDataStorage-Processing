"""Thin Mongo access layer (MLS-03). Queries are built by `queries.py`; this file only executes them.

`db` is a pymongo Database in production and an in-memory fake in tests (tests/fakes.py).
"""

from __future__ import annotations

from cg_serving.queries import ALERT_SORT, CASE_ALERTS_SORT, FEATURES_SORT


class Repo:
    def __init__(self, db):
        self.db = db

    def alerts(self, query: dict, limit: int) -> list[dict]:
        return list(self.db["alerts"].find(query, sort=ALERT_SORT, limit=limit))

    def alert(self, alert_id: str) -> dict | None:
        return self.db["alerts"].find_one({"_id": alert_id})

    def alerts_ascending(self, query: dict, limit: int) -> list[dict]:
        return list(
            self.db["alerts"].find(query, sort=[("detected_at_ts_us", 1), ("_id", 1)], limit=limit)
        )

    def cases(self, query: dict, sort: list[tuple[str, int]], limit: int) -> list[dict]:
        return list(self.db["cases"].find(query, sort=sort, limit=limit))

    def case(self, case_id: str) -> dict | None:
        return self.db["cases"].find_one({"_id": case_id})

    def case_alerts(self, case_id: str) -> list[dict]:
        return list(
            self.db["alerts"].find({"case_id": case_id}, sort=CASE_ALERTS_SORT, limit=500)
        )

    def features(self, query: dict, limit: int, *, newest: bool = False) -> list[dict]:
        """Rows ascending by window_start. newest=True takes the latest `limit` rows, still ascending."""
        if not newest:
            return list(
                self.db["symbol_features_recent"].find(query, sort=FEATURES_SORT, limit=limit)
            )
        rows = list(
            self.db["symbol_features_recent"].find(
                query, sort=[("window_start_ts_us", -1)], limit=limit
            )
        )
        return list(reversed(rows))

    def wallet(self, address: str) -> dict | None:
        return self.db["wallet_risk"].find_one({"_id": address})

    def edges_into(self, addresses: list[str], as_of_date: str, limit: int = 5000) -> list[dict]:
        query = {"dst": {"$in": addresses}, "as_of_date": as_of_date}
        return list(self.db["wallet_edges"].find(query, sort=[("total_usd", -1)], limit=limit))

    def exchanges_among(self, addresses: list[str]) -> set[str]:
        query = {"_id": {"$in": addresses}, "is_exchange_wallet": True}
        return {d["_id"] for d in self.db["wallet_risk"].find(query)}
