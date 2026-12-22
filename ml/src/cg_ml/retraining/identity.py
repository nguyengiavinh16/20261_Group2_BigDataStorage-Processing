"""Small stdlib-only identities, also importable inside the Airflow scheduler image."""

import hashlib
import json


def encoded(value) -> bytes:
    return (
        json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False) + "\n"
    ).encode()


def digest(value: bytes) -> str:
    return hashlib.sha256(value).hexdigest()
