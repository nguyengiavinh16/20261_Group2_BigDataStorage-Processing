"""Persistent attempts plus a model-wide lease. Local flock is for explicit offline runs only."""

import contextlib
import json
import threading
import uuid
from pathlib import Path

from cryptoguard_common.timeutil import now_us


class RunBusyError(RuntimeError):
    """Another worker owns the model lease."""


class LeaseLostError(RuntimeError):
    """The worker must not publish after losing ownership."""


class MongoLease:
    def __init__(self, collection, owner, options):
        self.collection, self.owner, self.options = collection, owner, options
        self.stopped, self.lost = threading.Event(), threading.Event()

    def renew(self):
        try:
            now = now_us()
            result = self.collection.update_one(
                {"_id": "cg-pump-model", "owner": self.owner, "expires_at_ts_us": {"$gt": now}},
                {
                    "$set": {
                        "expires_at_ts_us": now + int(self.options["lease_seconds"] * 1_000_000)
                    }
                },
            )
            if result.matched_count != 1:
                self.lost.set()
        except Exception:
            self.lost.set()

    def heartbeat(self):
        while not self.stopped.wait(self.options["heartbeat_seconds"]):
            self.renew()

    def check(self):
        self.renew()
        if self.lost.is_set():
            raise LeaseLostError("retraining lease lost; no candidate may be published")


class MongoRuns:
    def __init__(self, db, options):
        self.runs, self.locks, self.options = db.retraining_runs, db.retraining_locks, options

    def get(self, key):
        return self.runs.find_one({"_id": key})

    def save(self, key, values):
        values = {**values, "updated_at_ts_us": now_us()}
        self.runs.update_one({"_id": key}, {"$set": values}, upsert=True)
        return self.get(key)

    @contextlib.contextmanager
    def lock(self):
        from pymongo import ReturnDocument
        from pymongo.errors import DuplicateKeyError

        owner, now = uuid.uuid4().hex, now_us()
        try:
            self.locks.find_one_and_update(
                {"_id": "cg-pump-model", "expires_at_ts_us": {"$lte": now}},
                {
                    "$set": {
                        "owner": owner,
                        "expires_at_ts_us": now + int(self.options["lease_seconds"] * 1_000_000),
                    }
                },
                upsert=True,
                return_document=ReturnDocument.AFTER,
            )
        except DuplicateKeyError as exc:
            raise RunBusyError("another retraining run is active") from exc
        lease = MongoLease(self.locks, owner, self.options)
        worker = threading.Thread(target=lease.heartbeat, daemon=True)
        worker.start()
        try:
            yield lease
        finally:
            lease.stopped.set()
            worker.join(timeout=5)
            self.locks.delete_one({"_id": "cg-pump-model", "owner": owner})


class FileRuns:
    def __init__(self, folder: Path):
        self.folder = folder
        folder.mkdir(parents=True, exist_ok=True)

    def get(self, key):
        path = self.folder / f"{key}.json"
        return json.loads(path.read_text()) if path.exists() else None

    def save(self, key, values):
        row = {**(self.get(key) or {}), **values, "_id": key, "updated_at_ts_us": now_us()}
        temporary = self.folder / f".{key}.{uuid.uuid4().hex}"
        temporary.write_text(json.dumps(row, sort_keys=True, allow_nan=False))
        temporary.replace(self.folder / f"{key}.json")
        return row

    @contextlib.contextmanager
    def lock(self):
        import fcntl

        with (self.folder / "model.lock").open("a") as handle:
            try:
                fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError as exc:
                raise RunBusyError("another local retraining run is active") from exc
            try:
                yield self
            finally:
                fcntl.flock(handle, fcntl.LOCK_UN)

    def check(self):
        pass  # The OS holds this process's flock until the context ends, including on process death.
