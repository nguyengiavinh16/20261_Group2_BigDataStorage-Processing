"""PyFlink managed case state and Alert v1 stream."""

import logging
from collections.abc import Callable

from pyflink.common import Time, Types
from pyflink.datastream.functions import KeyedProcessFunction
from pyflink.datastream.state import StateTtlConfig, ValueStateDescriptor
from redis import Redis
from redis.backoff import NoBackoff
from redis.retry import Retry

from cryptoguard_common.log import get_logger, log_kv
from cryptoguard_common.timeutil import US_PER_SECOND, floor_to_window, now_us
from detector import model_context
from detector.alert_identity import retain_alert
from detector.baseline import ScoredFeature
from detector.cases import CaseProgress, build_alert
from detector.features import feature_key
from detector.metrics import (
    US_PER_MILLISECOND,
    DecisionMetrics,
    LatencyHistogram,
    live_alert_latency_ms,
)
from detector.model_scoring import load_scorer
from detector.multibranch import V2Settings, decide

MIN_CASE_STATE_TTL_SECONDS = 24 * 60 * 60


class DetectCases(KeyedProcessFunction):
    def __init__(
        self,
        pump_rule: dict,
        dump_rule: dict,
        case_merge_minutes: int,
        window_seconds: int,
        allowed_lateness_seconds: int,
        clock: Callable[[], int] = now_us,
        v2: V2Settings | None = None,
        identity_store: tuple[str, float] | None = None,
        bounded: bool = False,
    ):
        self.bounded = bounded
        self.v2 = v2
        self.identity_store = identity_store
        self.identity_client = None
        self.pump_rule = pump_rule
        self.dump_rule = dump_rule
        self.gap_us = case_merge_minutes * 60 * US_PER_SECOND
        self.window_seconds = window_seconds
        self.allowed_lateness_seconds = allowed_lateness_seconds
        self.clock = clock

    def open(self, runtime_context):
        # Processing-time TTL is a fallback if watermarks stop advancing.
        ttl_seconds = max(
            MIN_CASE_STATE_TTL_SECONDS,
            self.gap_us // US_PER_SECOND + self.window_seconds + self.allowed_lateness_seconds,
        )
        ttl = (
            StateTtlConfig.new_builder(Time.seconds(ttl_seconds))
            .set_update_type(StateTtlConfig.UpdateType.OnCreateAndWrite)
            .set_state_visibility(StateTtlConfig.StateVisibility.NeverReturnExpired)
            .build()
        )
        prefix = "detector-replay" if self.bounded else "detector"
        descriptor = ValueStateDescriptor(f"{prefix}-case-progress", Types.PICKLED_BYTE_ARRAY())
        if not self.bounded:
            descriptor.enable_time_to_live(ttl)
        self.progress = runtime_context.get_state(descriptor)
        self.metrics = runtime_context.get_metrics_group()
        self.outcomes = DecisionMetrics(self.metrics)
        self.scorer = load_scorer() if self.v2 and self.v2.model else None
        if self.scorer is not None:
            # 6 h of minutes per key for look-back models; same TTL as the case state.
            lookback = ValueStateDescriptor(f"{prefix}-model-context", Types.PICKLED_BYTE_ARRAY())
            if not self.bounded:
                lookback.enable_time_to_live(ttl)
            self.lookback = runtime_context.get_state(lookback)
        if self.v2:
            history = ValueStateDescriptor(f"{prefix}-v2-history", Types.PICKLED_BYTE_ARRAY())
            if not self.bounded:
                history.enable_time_to_live(ttl)
            self.history = runtime_context.get_state(history)
            self.changed = self.metrics.counter("cg_detector_revised_features_total")
            self.complete_context = self.metrics.counter("cg_detector_complete_5m_total")
            self.branches = {}
            if self.identity_store and self.v2.alert_id_ttl_seconds:
                url, timeout = self.identity_store
                self.identity_client = Redis.from_url(
                    url,
                    socket_connect_timeout=timeout,
                    socket_timeout=timeout,
                    retry=Retry(NoBackoff(), 0),
                )
                self.reused = self.metrics.counter("cg_detector_alert_id_reused_total")
                self.identity_errors = self.metrics.counter("cg_detector_alert_id_errors_total")
        self.alert_counters = {}
        self.latency = None
        self.logger = get_logger(__name__)

    def _cleanup_at_ms(self, progress: CaseProgress) -> int:
        last_start_us = progress.window_start_ts_us
        if progress.case is not None:
            deadline_us = progress.case.last_window_end_ts_us + self.gap_us
            last_start_us = max(last_start_us, floor_to_window(deadline_us, self.window_seconds))
        # The last eligible window still has to close and finish emitting late revisions.
        retention_us = (self.window_seconds + self.allowed_lateness_seconds) * US_PER_SECOND
        return (last_start_us + retention_us) // US_PER_MILLISECOND

    def process_element(self, scored: ScoredFeature, ctx):
        previous, previous_timer = self.progress.value() or (None, None)
        history = self.history.value() if self.v2 else None
        detected_at = self.clock()
        prediction, lookback = None, None
        if self.scorer is not None:
            prediction, lookback = model_context.predict(
                self.scorer, self.lookback.value(), scored.feature, self.v2.model_alerts
            )
        result = decide(
            previous,
            scored,
            self.pump_rule,
            self.dump_rule,
            gap_us=self.gap_us,
            detected_at_ts_us=detected_at,
            v2=self.v2,
            history=history,
            model=prediction,
        )
        current, hit = result.progress, result.hit
        if result.history is not None:
            if (
                history
                and scored.feature["window_start_ts_us"] <= history[-1]["window_start_ts_us"]
            ) and history != result.history:
                self.changed.inc()
            self.history.update(result.history)
        if previous is None or current.window_start_ts_us > previous.window_start_ts_us:
            self.outcomes.observe(scored.feature, hit is not None)
            if result.context and result.context["is_complete"]:
                self.complete_context.inc()
            for signal in result.signals:
                status = "hit" if signal.score else "quiet" if signal.eligible else "unavailable"
                key = signal.branch, status
                if key not in self.branches:
                    group = self.metrics.add_group("branch", signal.branch).add_group(
                        "status", status
                    )
                    self.branches[key] = group.counter("cg_detector_signals_total")
                self.branches[key].inc()
        if current != previous:
            timers = ctx.timer_service()
            cleanup = self._cleanup_at_ms(current)
            if cleanup != previous_timer:
                if previous_timer is not None:
                    timers.delete_event_time_timer(previous_timer)
                timers.register_event_time_timer(cleanup)
            self.progress.update((current, cleanup))
        if lookback is not None:
            self.lookback.update(model_context.after_decision(lookback, hit, scored.feature))
        if hit is not None:
            alert = build_alert(
                hit,
                scored.feature,
                current.case.case_id,
                model_version=result.model_version,
                detected_at_ts_us=detected_at,
            )
            if self.identity_client is not None:
                alert, status = retain_alert(
                    alert, self.identity_client.set, self.v2.alert_id_ttl_seconds
                )
                if status == "reused":
                    self.reused.inc()
                elif status == "error":
                    self.identity_errors.inc()
            self._observe_alert(alert)
            yield alert

    def close(self):
        if self.identity_client is not None:
            self.identity_client.close()

    def _observe_alert(self, alert: dict) -> None:
        alert_type, severity = labels = alert["alert_type"], alert["severity"]
        if labels not in self.alert_counters:
            group = self.metrics.add_group("alert_type", alert_type).add_group("severity", severity)
            self.alert_counters[labels] = group.counter("cg_detector_alerts_total")
        self.alert_counters[labels].inc()

        latency_ms = live_alert_latency_ms(alert)
        if latency_ms is not None:
            if self.latency is None:
                self.latency = LatencyHistogram(self.metrics)
            self.latency.observe(latency_ms)
        log_kv(
            self.logger,
            logging.INFO,
            "alert_detected",
            alert_id=alert["alert_id"],
            case_id=alert["case_id"],
            alert_type=alert_type,
            severity=severity,
            symbol=alert["symbol"],
            exchange=alert["exchange"],
            replay_run_id=alert["replay_run_id"],
            window_end_ts_us=alert["window_end_ts_us"],
            detected_at_ts_us=alert["detected_at_ts_us"],
            latency_ms=latency_ms,
        )

    def on_timer(self, timestamp, ctx):
        stored = self.progress.value()
        if stored is not None and timestamp == stored[1]:
            self.progress.clear()
        return ()


def _case_key(scored: ScoredFeature) -> tuple[str, str, str]:
    return feature_key(scored.feature)


def case_alerts(
    scored,
    pump_rule: dict,
    dump_rule: dict,
    *,
    case_merge_minutes: int,
    window_seconds: int,
    allowed_lateness_seconds: int,
    clock: Callable[[], int] = now_us,
    v2: V2Settings | None = None,
    identity_store: tuple[str, float] | None = None,
    bounded: bool = False,
):
    key_type = Types.TUPLE([Types.STRING(), Types.STRING(), Types.STRING()])
    return (
        scored.key_by(_case_key, key_type=key_type)
        .process(
            DetectCases(
                pump_rule,
                dump_rule,
                case_merge_minutes,
                window_seconds,
                allowed_lateness_seconds,
                clock,
                v2,
                identity_store,
                bounded=bounded,
            )
        )
        .name("Detect alert cases")
        .uid("detector-alert-cases-v2" if v2 else "detector-alert-cases")
    )
