"""DET-08. Evaluate a bounded transfer history as of one market decision."""

import math
from collections import Counter
from collections.abc import Callable
from dataclasses import dataclass, replace
from decimal import Decimal

from cryptoguard_common.contracts import ContractError, validate
from cryptoguard_common.timeutil import US_PER_SECOND
from detector.baseline import ScoredFeature
from detector.rules import RuleHit
from detector.wallet_lookup import lookup_wallets

REASON = "RISKY_INFLOW_TO_EXCHANGE"
TransferRecord = tuple[str | bytes, dict]
WalletGet = Callable[[str], bytes | str | None]


def _finite(value) -> bool:
    try:
        return type(value) in (int, float) and math.isfinite(value)
    except OverflowError:
        return False


@dataclass(frozen=True)
class InflowSettings:
    """Construct from detector.inflow in the simulation profile."""

    window_minutes: int
    min_risk: float
    threshold_usd: float
    max_boost: float
    max_age_days: int
    rule_version: str
    enabled: bool = False

    def __post_init__(self):
        if type(self.enabled) is not bool:
            raise ValueError("inflow.enabled must be boolean")
        if type(self.window_minutes) is not int or self.window_minutes < 1:
            raise ValueError("inflow.window_minutes must be a positive integer")
        if type(self.max_age_days) is not int or self.max_age_days < 0:
            raise ValueError("inflow.max_age_days must be a non-negative integer")
        if not _finite(self.min_risk) or not 0 <= self.min_risk <= 1:
            raise ValueError("inflow.min_risk must be in [0, 1]")
        if not _finite(self.threshold_usd) or self.threshold_usd <= 0:
            raise ValueError("inflow.threshold_usd must be finite and positive")
        if not _finite(self.max_boost) or not 0 < self.max_boost <= 1:
            raise ValueError("inflow.max_boost must be in (0, 1]")
        if not isinstance(self.rule_version, str) or not self.rule_version.strip():
            raise ValueError("inflow.rule_version must identify the enriched pump rule")


@dataclass(frozen=True)
class InflowWindow:
    settings: InflowSettings
    window_end_ts_us: int
    decision_ts_us: int
    replay_run_id: str | None = None

    def __post_init__(self):
        if self.decision_ts_us < self.window_end_ts_us:
            raise ValueError("inflow decision precedes the market window end")

    @property
    def active(self) -> bool:
        return self.settings.enabled and self.replay_run_id is None

    @property
    def start_ts_us(self) -> int:
        return self.window_end_ts_us - self.settings.window_minutes * 60 * US_PER_SECOND


@dataclass(frozen=True)
class InflowChange:
    exchange: str
    usd: Decimal


@dataclass(frozen=True)
class TransferState:
    # A retained empty entry is a retraction, including one received before confirmation.
    original: InflowChange | None


@dataclass(frozen=True)
class InflowSignal:
    exchange: str
    usd: Decimal
    window: InflowWindow

    def matches(self, feature: dict) -> bool:
        return (
            self.window.active
            and feature.get("replay_run_id") is None
            and self.exchange == feature["exchange"] != "ALL"
            and self.window.window_end_ts_us == feature["window_end_ts_us"]
            and feature["computed_at_ts_us"] <= self.window.decision_ts_us
            and math.isfinite(float(self.usd))
            and self.usd >= Decimal(str(self.window.settings.threshold_usd))
        )


def event_key(record: TransferRecord) -> str:
    """Route malformed payloads to validation without allocating state for them."""
    transfer = record[1]
    key = transfer.get("event_id") if isinstance(transfer, dict) else None
    return key if isinstance(key, str) else ""


def transition(
    previous: TransferState | None, record: TransferRecord, get: WalletGet, window: InflowWindow
) -> tuple[TransferState | None, InflowChange | None, str]:
    """Process one delivery. Corrections use the original venue and USD, even on lookup failure."""
    if not window.active:
        return previous, None, "disabled" if not window.settings.enabled else "replay"
    key, transfer = record
    try:
        validate(transfer, "onchain_transfer.v1")
    except ContractError:
        return previous, None, "invalid_transfer"
    token = transfer["token_address"]
    if key not in (token, token.encode()):
        return previous, None, "wrong_key"
    if event_key(record) != f"{transfer['chain']}:{transfer['tx_hash']}:{transfer['log_index']}":
        return previous, None, "invalid_id"
    if max(transfer["ingest_ts_us"], transfer["block_ts_us"]) > window.decision_ts_us:
        return previous, None, "future_transfer"
    if transfer["status"] == "pending":
        return previous, None, "pending"
    if previous is not None:
        if previous.original is None or transfer["status"] == "confirmed":
            return previous, None, "duplicate"
        old = previous.original
        return TransferState(None), InflowChange(old.exchange, -old.usd), "retracted"

    if not window.start_ts_us <= transfer["block_ts_us"] < window.window_end_ts_us:
        return None, None, "outside_window"
    if transfer["status"] == "retracted":
        return TransferState(None), None, "retracted_first"
    amount = transfer.get("amount_usd")
    if not _finite(amount) or amount <= 0:
        return None, None, "missing_usd"
    exchange, status = lookup_wallets(
        transfer,
        get,
        decision_ts_us=window.decision_ts_us,
        max_age_days=window.settings.max_age_days,
        min_risk=window.settings.min_risk,
    )
    if exchange is None:
        return None, None, status
    change = InflowChange(exchange, Decimal(str(amount)))
    return TransferState(change), change, "confirmed"


class InflowBook:
    """Local equivalent of the two keyed operators. Use one book per decision cutoff."""

    def __init__(self, window: InflowWindow):
        self.window = window
        self.events: dict[str, TransferState] = {}
        self.totals: dict[str, Decimal] = {}
        self.counts: Counter[str] = Counter()

    def observe(self, record: TransferRecord, get: WalletGet) -> None:
        key = event_key(record)
        state, change, status = transition(self.events.get(key), record, get, self.window)
        self.counts[status] += 1
        if state is not None:
            self.events[key] = state
        if change is not None:
            exchange = change.exchange
            self.totals[exchange] = self.totals.get(exchange, Decimal(0)) + change.usd

    def attach(self, scored: ScoredFeature) -> ScoredFeature:
        total = self.totals.get(scored.feature["exchange"], Decimal(0))
        return attach_inflow(scored, total, self.window)


def attach_inflow(scored: ScoredFeature, total: Decimal, window: InflowWindow) -> ScoredFeature:
    """Carry a frozen exchange snapshot alongside the unchanged SymbolFeatures1m record."""
    signal = InflowSignal(scored.feature["exchange"], total, window)
    if not signal.matches(scored.feature):
        return scored if scored.inflow is None else replace(scored, inflow=None)
    return replace(scored, inflow=signal)


def inflow_reason(scored: ScoredFeature, *, detected_at_ts_us: int) -> dict | None:
    """Share the same frozen exchange snapshot and decision cutoff across V1 and V2."""
    signal = scored.inflow
    if (
        signal is None
        or not signal.matches(scored.feature)
        or signal.window.decision_ts_us > detected_at_ts_us
    ):
        return None
    settings = signal.window.settings
    return {
        "code": REASON,
        "value": float(signal.usd),
        "threshold": settings.threshold_usd,
        "description": (
            f"Exchange-wide risky inflow to {signal.exchange} over {settings.window_minutes} min. "
            "The transfers do not identify which asset, if any, was purchased."
        ),
    }


def enrich_pump(hit: RuleHit, scored: ScoredFeature, *, detected_at_ts_us: int) -> RuleHit:
    """Apply once, after case assignment. Inflow alone can never open a case."""
    if hit.alert_type != "PUMP_SUSPECTED" or any(r["code"] == REASON for r in hit.reasons):
        return hit
    reason = inflow_reason(scored, detected_at_ts_us=detected_at_ts_us)
    if reason is None:
        return hit
    settings = scored.inflow.window.settings
    return replace(
        hit,
        risk_score=min(1.0, round(hit.risk_score + settings.max_boost, 4)),
        rule_version=settings.rule_version,
        reasons=[*hit.reasons, reason],
    )
