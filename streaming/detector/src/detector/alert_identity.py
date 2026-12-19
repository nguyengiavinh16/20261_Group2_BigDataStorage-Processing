"""Reuse the original v1 alert across at-least-once redelivery, never drop a retry."""

import json
from uuid import UUID

from redis.exceptions import RedisError

from cryptoguard_common.contracts import validate


def identity_key(alert: dict) -> str:
    run = alert["replay_run_id"]
    identity = (
        "live" if run is None else "replay",
        run,
        alert["symbol"],
        alert["exchange"],
        alert["case_id"],
        alert["alert_type"],
        alert["window_start_ts_us"],
        alert["window_end_ts_us"],
        alert["rule_version"],
        alert["model_version"],
    )
    return "cg:detector:v2:alert:" + json.dumps(identity, separators=(",", ":"))


def retain_alert(alert: dict, set_value, ttl_seconds: int) -> tuple[dict, str]:
    """Redis 7 SET NX GET returns the prior value atomically, without extending its TTL.

    Cache the payload before emitting. A crash may happen before Kafka acknowledges
    the first write, so a cache hit must still flow through the same sink.
    """
    key = identity_key(alert)
    payload = json.dumps(alert, allow_nan=False, separators=(",", ":"))
    try:
        previous = set_value(key, payload, nx=True, get=True, ex=ttl_seconds)
        if previous is None:
            return alert, "new"
        original = json.loads(previous)
        validate(original, "alert.v1")
        if UUID(original["alert_id"]).version != 4 or identity_key(original) != key:
            return alert, "error"
        return original, "reused"
    except (RedisError, ValueError, TypeError, KeyError, AttributeError):
        # Do not lose the alert if Redis is down or its entry is unreadable.
        return alert, "error"
