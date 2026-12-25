"""DET-11 look-back for models that need the minutes before (`cg-pump-model-gold`). Pure, kept in keyed state.

One state per detector key (mode, run, symbol, exchange). It holds the last CONTEXT_MINUTES of complete 60 s
minutes, as R4's batch scoring sees them (cg_ml.training.dataset.prepare keeps complete windows only; a missing
or incomplete minute counts as no trade). The look-back starts at the first minute this key has seen, so the
first 6 hours after a fresh start score with NaN look-back features instead of guessing zero volume.
A gap of more than one whole UTC day starts a new run, as in cg_batch.pump_model.context_features.

It also remembers the last model alert, for the model's cooldown (R4: the same symbol stays silent for
cooldown_minutes after an alert).
"""

from bisect import bisect_left
from dataclasses import dataclass, replace

MINUTE_US = 60_000_000
DAY_US = 86_400_000_000
KEEP_MINUTES = 360  # cg_ml.scoring.CONTEXT_MINUTES: rows from t - 6 h up to t are kept


@dataclass(frozen=True)
class ModelContext:
    loaded_from_us: int
    rows: tuple  # cg_ml.scoring.ContextRow, sorted by ts, no duplicates
    last_alert_us: int | None = None


def _keeps(feature: dict) -> bool:
    return bool(feature.get("is_complete")) and feature.get("window_seconds") == 60


def observe(state: ModelContext | None, feature: dict, keep_minutes: int) -> ModelContext | None:
    """Add (or revise) this minute. Incomplete minutes are left out, like the batch training rows."""
    if not _keeps(feature):
        return state
    from cg_ml.scoring import context_row

    row = context_row(feature)
    ts = row[0]
    if state is None or ts // DAY_US - state.rows[-1][0] // DAY_US > 1:
        return ModelContext(ts, (row,), state.last_alert_us if state else None)
    if ts < state.loaded_from_us:
        return state  # older than the run: it cannot be placed, keep the look-back unknown
    rows = list(state.rows)
    at = bisect_left([r[0] for r in rows], ts)
    if at < len(rows) and rows[at][0] == ts:
        rows[at] = row
    else:
        rows.insert(at, row)
    oldest = rows[-1][0] - keep_minutes * MINUTE_US
    return replace(state, rows=tuple(r for r in rows if r[0] >= oldest))


def context_of(state: ModelContext | None, feature: dict) -> list[float] | None:
    """Look-back features of this minute, None when it is not in the state (incomplete or too old)."""
    if state is None or not _keeps(feature):
        return None
    from cg_ml.scoring import context_vector

    ts = int(feature["window_start_ts_us"])
    times = [r[0] for r in state.rows]
    at = bisect_left(times, ts)
    if at == len(times) or times[at] != ts:
        return None
    return context_vector(
        list(state.rows[: at + 1]), state.loaded_from_us, feature.get("baseline_volume_usd")
    )


def warmed_up(state: ModelContext | None, ts_us: int) -> bool:
    """The whole look-back is known. Before that the model may support a rule pump but not open one alone:
    the batch training always loaded the day before, so its rows rarely had an unknown look-back."""
    return state is not None and ts_us - state.loaded_from_us >= KEEP_MINUTES * MINUTE_US


def cooled_down(state: ModelContext | None, ts_us: int, cooldown_minutes: int | None) -> bool:
    if state is None or state.last_alert_us is None or not cooldown_minutes:
        return True
    return ts_us - state.last_alert_us >= cooldown_minutes * MINUTE_US


def record_alert(state: ModelContext | None, ts_us: int) -> ModelContext | None:
    if state is None:
        return None
    last = state.last_alert_us
    return replace(state, last_alert_us=ts_us if last is None else max(last, ts_us))


def predict(scorer, state: ModelContext | None, feature: dict, model_alerts: bool):
    """One minute through the look-back: (prediction or None, new state). Same steps in Flink and offline replay."""
    state = observe(state, feature, KEEP_MINUTES)
    prediction = scorer.score(feature, context_of(state, feature))
    if prediction is not None and model_alerts:
        ts = feature["window_start_ts_us"]
        needs = getattr(scorer, "needs_context", False)
        opens = (not needs or warmed_up(state, ts)) and cooled_down(
            state, ts, scorer.cooldown_minutes
        )
        prediction = replace(prediction, opens_alert=opens)
    return prediction, state


def after_decision(state: ModelContext | None, hit, feature: dict) -> ModelContext | None:
    """Start the cooldown when the emitted alert carries the model's reason."""
    if hit is not None and any(r.get("code") == "MODEL_SCORE_HIGH" for r in hit.reasons):
        return record_alert(state, feature["window_start_ts_us"])
    return state
