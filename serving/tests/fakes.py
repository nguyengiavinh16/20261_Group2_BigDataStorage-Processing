"""In-memory stand-in for the pymongo Database, supporting only the operators the serving code uses
(equality, $gte/$gt/$lte/$lt/$eq/$in, $and, $or) plus find(sort, limit) and find_one.

Used by unit tests so pagination and filter logic run without a Mongo server. Real Mongo behaviour
is covered by the integration test (`-m integration`, needs `make up-serving`).
"""

from __future__ import annotations


def _sort_key(value):
    return (value is None, value)


def matches(doc: dict, query: dict) -> bool:
    for key, cond in query.items():
        if key == "$and":
            if not all(matches(doc, c) for c in cond):
                return False
        elif key == "$or":
            if not any(matches(doc, c) for c in cond):
                return False
        else:
            value = doc.get(key)
            if isinstance(cond, dict) and cond and all(k.startswith("$") for k in cond):
                for op, arg in cond.items():
                    if op == "$gte" and not (value is not None and value >= arg):
                        return False
                    if op == "$gt" and not (value is not None and value > arg):
                        return False
                    if op == "$lte" and not (value is not None and value <= arg):
                        return False
                    if op == "$lt" and not (value is not None and value < arg):
                        return False
                    if op == "$eq" and value != arg:
                        return False
                    if op == "$in" and value not in arg:
                        return False
            elif value != cond:
                return False
    return True


class FakeCollection:
    def __init__(self, docs=None):
        self.docs = [dict(d) for d in (docs or [])]

    def find(self, query=None, sort=None, limit=0):
        out = [d for d in self.docs if matches(d, query or {})]
        for key, direction in reversed(sort or []):
            out.sort(key=lambda d, k=key: _sort_key(d.get(k)), reverse=direction == -1)
        if limit:
            out = out[:limit]
        return iter(out)

    def find_one(self, query=None):
        rows = list(self.find(query, limit=1))
        return rows[0] if rows else None


class FakeDB(dict):
    """db["alerts"] style access, like pymongo.database.Database."""

    def __missing__(self, name):
        self[name] = FakeCollection()
        return self[name]
