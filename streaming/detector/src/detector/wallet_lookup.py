"""Read DET-08 exchange membership and point-in-time sender risk via Redis GET."""

import json
import math
from collections.abc import Callable
from datetime import date, datetime
from functools import cache

from cryptoguard_common.contracts import validate
from cryptoguard_common.paths import contracts_dir
from cryptoguard_common.timeutil import US_PER_SECOND, UTC

try:
    from redis.exceptions import RedisError
except ImportError:  # Offline simulation only needs a mapping's get method.
    _GET_ERRORS = (OSError,)
else:
    _GET_ERRORS = (OSError, RedisError)


@cache
def _exchanges() -> set[str]:
    schema = contracts_dir() / "schemas" / "alert.v1.schema.json"
    properties = json.loads(schema.read_text(encoding="utf-8"))["properties"]
    return set(properties["exchange"]["enum"]) - {"ALL"}


def _utc_date(ts_us: int) -> date:
    return datetime.fromtimestamp(ts_us // US_PER_SECOND, tz=UTC).date()


def lookup_wallets(
    transfer: dict,
    get: Callable[[str], bytes | str | None],
    *,
    decision_ts_us: int,
    max_age_days: int,
    min_risk: float,
) -> tuple[str | None, str]:
    """Qualify a validated transfer using only wallet data known at the decision."""
    try:
        exchange = get(f"exchange_wallet:{transfer['to_address']}")
        if isinstance(exchange, bytes):
            exchange = exchange.decode("utf-8")
    except UnicodeDecodeError:
        return None, "unknown_exchange"
    except _GET_ERRORS:
        return None, "redis_error"
    if not isinstance(exchange, str) or exchange not in _exchanges():
        return None, "unknown_exchange"

    try:
        payload = get(f"wallet_risk:{transfer['from_address']}")
    except UnicodeDecodeError:
        return None, "invalid_wallet"
    except _GET_ERRORS:
        return None, "redis_error"
    if payload is None:
        return None, "missing_wallet"
    try:
        wallet = json.loads(payload)
        validate(wallet, "wallet_risk.v1")
        as_of = date.fromisoformat(wallet["as_of_date"])
        computed = wallet["computed_at_ts_us"]
        computed_day = _utc_date(computed)
    except (TypeError, ValueError, OverflowError, OSError, RecursionError):
        return None, "invalid_wallet"

    if wallet["chain"] != transfer["chain"] or wallet["address"] != transfer["from_address"]:
        return None, "invalid_wallet"
    # Python's JSON decoder accepts NaN and can overflow large exponents to infinity.
    if any(isinstance(v, float) and not math.isfinite(v) for v in wallet.values()):
        return None, "invalid_wallet"
    decision_day = _utc_date(decision_ts_us)
    timestamps = (computed, wallet.get("first_seen_ts_us"), wallet.get("last_seen_ts_us"))
    if as_of > decision_day or any(ts is not None and ts > decision_ts_us for ts in timestamps):
        return None, "future_wallet"
    if (decision_day - min(as_of, computed_day)).days > max_age_days:
        return None, "stale_wallet"
    if as_of > computed_day:
        return None, "invalid_wallet"
    if wallet["risk_score"] < min_risk:
        return None, "low_risk"
    return exchange, "eligible"
