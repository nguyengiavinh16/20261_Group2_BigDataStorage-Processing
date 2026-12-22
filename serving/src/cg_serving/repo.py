"""Thin Mongo access layer (MLS-03). Queries are built by `queries.py`; this file only executes them.

`db` is a pymongo Database in production and an in-memory fake in tests (tests/fakes.py).
"""

from __future__ import annotations

from cg_serving.queries import ALERT_SORT, CASE_ALERTS_SORT, FEATURES_SORT


class Repo:
    def __init__(self, db, *, mode: str = "live", run_id: str | None = None):
        if mode not in {"live", "replay"} or (mode == "replay" and not run_id):
            raise ValueError("replay mode requires a replay_run_id")
        self.db = db
        self.mode, self.run_id = mode, run_id
        self.alert_collection = "alerts_replay" if mode == "replay" else "alerts"
        self.case_collection = "cases_replay" if mode == "replay" else "cases"
        self.feature_collection = (
            "symbol_features_replay" if mode == "replay" else "symbol_features_recent"
        )

    def scoped(self, query: dict) -> dict:
        return {"$and": [query, {"replay_run_id": self.run_id}]} if self.mode == "replay" else query

    def alerts(self, query: dict, limit: int) -> list[dict]:
        return list(
            self.db[self.alert_collection].find(self.scoped(query), sort=ALERT_SORT, limit=limit)
        )

    def alert(self, alert_id: str) -> dict | None:
        return self.db[self.alert_collection].find_one(self.scoped({"_id": alert_id}))

    def alerts_ascending(self, query: dict, limit: int) -> list[dict]:
        return list(
            self.db[self.alert_collection].find(
                self.scoped(query), sort=[("detected_at_ts_us", 1), ("_id", 1)], limit=limit
            )
        )

    def cases(self, query: dict, sort: list[tuple[str, int]], limit: int) -> list[dict]:
        return list(self.db[self.case_collection].find(self.scoped(query), sort=sort, limit=limit))

    def case(self, case_id: str) -> dict | None:
        key = f"{self.run_id}|{case_id}" if self.mode == "replay" else case_id
        return self.db[self.case_collection].find_one(self.scoped({"_id": key}))

    def case_alerts(self, case_id: str) -> list[dict]:
        return list(
            self.db[self.alert_collection].find(
                self.scoped({"case_id": case_id}), sort=CASE_ALERTS_SORT, limit=500
            )
        )

    def features(self, query: dict, limit: int, *, newest: bool = False) -> list[dict]:
        """Rows ascending by window_start. newest=True takes the latest `limit` rows, still ascending."""
        if not newest:
            return list(
                self.db[self.feature_collection].find(
                    self.scoped(query), sort=FEATURES_SORT, limit=limit
                )
            )
        rows = list(
            self.db[self.feature_collection].find(
                self.scoped(query), sort=[("window_start_ts_us", -1)], limit=limit
            )
        )
        return list(reversed(rows))

    def wallet(self, address: str) -> dict | None:
        return self.db["wallet_risk"].find_one({"_id": address})

    def feed(self, query: dict, limit: int) -> list[dict]:
        return list(
            self.db[self.alert_collection].find(
                self.scoped(query), sort=[("_stored_at_ts_us", 1), ("_id", 1)], limit=limit
            )
        )

    def quality(self, query: dict, limit: int) -> list[dict]:
        return list(
            self.db["data_quality_daily"].find(query, sort=[("dt", 1), ("source", 1)], limit=limit)
        )

    def market_rows(self, query: dict, limit: int) -> list[dict]:
        return list(
            self.db[self.feature_collection].find(
                self.scoped(query), sort=[("window_start_ts_us", -1), ("_id", 1)], limit=limit
            )
        )

    def model_summary(self) -> dict | None:
        if self.mode != "replay":
            return None
        return self.db["model_runs"].find_one({"_id": self.run_id})

    def model_runs(self, limit: int) -> list[dict]:
        return list(self.db["model_runs"].find({}, sort=[("_id", -1)], limit=limit))

    def retraining_runs(self, limit: int) -> list[dict]:
        return list(
            self.db["retraining_runs"].find(
                {},
                projection={"report": 0},
                sort=[("updated_at_ts_us", -1), ("_id", -1)],
                limit=limit,
            )
        )

    def model_scores(self, query: dict, limit: int) -> list[dict]:
        if self.mode != "replay":
            return []
        rows = list(
            self.db["model_scores_replay"].find(
                self.scoped(query), sort=[("window_start_ts_us", -1), ("_id", -1)], limit=limit
            )
        )
        return list(reversed(rows))

    def edges_into(self, addresses: list[str], as_of_date: str, limit: int = 5000) -> list[dict]:
        query = {"dst": {"$in": addresses}, "as_of_date": as_of_date}
        return list(self.db["wallet_edges"].find(query, sort=[("total_usd", -1)], limit=limit))

    def exchanges_among(self, addresses: list[str]) -> set[str]:
        query = {"_id": {"$in": addresses}, "is_exchange_wallet": True}
        return {d["_id"] for d in self.db["wallet_risk"].find(query)}
