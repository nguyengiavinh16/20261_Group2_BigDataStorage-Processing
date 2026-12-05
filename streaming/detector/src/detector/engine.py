"""Deterministic pure-Python DetectorEngine wiring windows -> baseline -> rules -> enrich -> cases."""

from __future__ import annotations

from collections.abc import Callable
from typing import Any, Literal

from cryptoguard_common.config import load_config
from cryptoguard_common.contracts import validate
from cryptoguard_common.timeutil import now_us
from detector.baseline import BaselineProvider, CombinedBaselineProvider, OnlineBaseline, RedisBaseline
from detector.cases import CaseTracker, build_alert
from detector.enrich import (
    ModelScorer,
    NewsLookup,
    RedisNewsLookup,
    RedisWalletRiskLookup,
    WalletRiskLookup,
    enrich_hit_with_inflow,
)
from detector.metrics import ALERTS_TOTAL, EVENT_TO_ALERT_MS, LATE_EVENTS_TOTAL, TRADES_TOTAL, WINDOWS_TOTAL
from detector.rules import CrossVenueRule, RuleHit, evaluate_dump, evaluate_pump, evaluate_wash_trading
from detector.windows import TumblingWindowAggregator, WindowMicroStats

OutputKind = Literal["features", "alert", "late"]
DetectorOutput = tuple[OutputKind, dict[str, Any]]


class DetectorEngine:
    """Stateful deterministic detection pipeline shared by tests, local_runner, and PyFlink."""

    def __init__(
        self,
        *,
        cfg: dict[str, Any] | None = None,
        baseline_provider: BaselineProvider | None = None,
        wallet_lookup: WalletRiskLookup | None = None,
        news_lookup: NewsLookup | None = None,
        model_scorer: ModelScorer | None = None,
        clock_us: Callable[[], int] = now_us,
        use_external_services: bool = False,
        enable_wash_rule: bool = True,
        enable_cross_venue_rule: bool = True,
    ) -> None:
        self.cfg = cfg or load_config()
        dcfg = self.cfg["detector"]
        self.window_aggregator = TumblingWindowAggregator(
            window_sizes_s=dcfg.get("windows_seconds", [60, 300]),
            watermark_seconds=int(dcfg.get("watermark_seconds", 5)),
        )
        if baseline_provider is not None:
            self.baseline_provider = baseline_provider
        elif use_external_services:
            self.baseline_provider = CombinedBaselineProvider(RedisBaseline(), OnlineBaseline())
        else:
            self.baseline_provider = OnlineBaseline()

        self.pump_rule = dcfg["pump_rule"]
        self.dump_rule = dcfg["dump_rule"]
        self.case_tracker = CaseTracker(int(dcfg.get("case_merge_minutes", 30)))
        self.cross_venue_rule = CrossVenueRule() if enable_cross_venue_rule else None
        self.enable_wash_rule = enable_wash_rule

        self.wallet_lookup: WalletRiskLookup | None = (
            wallet_lookup if wallet_lookup is not None else (RedisWalletRiskLookup() if use_external_services else None)
        )
        self.news_lookup: NewsLookup | None = (
            news_lookup if news_lookup is not None else (RedisNewsLookup() if use_external_services else None)
        )
        self.model_scorer: ModelScorer | None = (
            model_scorer if model_scorer is not None else (ModelScorer() if use_external_services else None)
        )
        self._clock_us = clock_us

    def process_trade(self, trade: dict[str, Any]) -> list[DetectorOutput]:
        validate(trade, "canonical_trade.v1")
        TRADES_TOTAL.inc()
        outputs: list[DetectorOutput] = []

        closed, is_late = self.window_aggregator.add_trade(trade)
        if is_late:
            LATE_EVENTS_TOTAL.inc()
            outputs.append(("late", trade))

        for feats, micro in closed:
            self._handle_closed_window(feats, micro, outputs)
        return outputs

    def flush_all(self) -> list[DetectorOutput]:
        outputs: list[DetectorOutput] = []
        for feats, micro in self.window_aggregator.flush_all():
            self._handle_closed_window(feats, micro, outputs)
        return outputs

    def _emit_alert(
        self,
        hit: RuleHit,
        feats: dict[str, Any],
        outputs: list[DetectorOutput],
        *,
        model_version: str | None = None,
    ) -> None:
        hit = enrich_hit_with_inflow(hit, feats, self.wallet_lookup)
        case_id = self.case_tracker.assign(
            feats["symbol"],
            feats["exchange"],
            feats["window_start_ts_us"],
            feats["window_end_ts_us"],
            hit.alert_type,
        )
        is_replay = bool(feats.get("replay_run_id"))
        det_us = (
            int(feats["window_end_ts_us"]) + self.window_aggregator.watermark_us
            if is_replay
            else int(self._clock_us())
        )
        alert = build_alert(
            hit,
            feats,
            case_id,
            model_version=model_version,
            detected_at_ts_us=det_us,
        )
        validate(alert, "alert.v1")
        ALERTS_TOTAL.labels(type=hit.alert_type).inc()
        EVENT_TO_ALERT_MS.observe(max(0.0, (det_us - int(feats["window_end_ts_us"])) / 1000.0))
        outputs.append(("alert", alert))

    def _handle_closed_window(
        self, feats: dict[str, Any], micro: WindowMicroStats, outputs: list[DetectorOutput]
    ) -> None:
        self.baseline_provider.evaluate_and_update(feats)
        WINDOWS_TOTAL.labels(window=f"{feats['window_seconds']}s").inc()
        outputs.append(("features", feats))

        base_asset = feats["symbol"].split("-")[0]
        has_news = (
            self.news_lookup.has_recent_news(base_asset, feats["window_end_ts_us"])
            if self.news_lookup is not None
            else None
        )

        pump_hit = evaluate_pump(feats, self.pump_rule, has_news=has_news)
        model_version: str | None = None
        if self.model_scorer is not None and feats.get("volume_z") is not None:
            scored = self.model_scorer.score(feats, qty_entropy=micro.qty_entropy)
            if scored is not None:
                prob, model_version = scored
                if pump_hit is not None:
                    pump_hit = RuleHit(
                        pump_hit.alert_type,
                        max(pump_hit.risk_score, round(prob, 4)),
                        pump_hit.rule_version,
                        pump_hit.reasons
                        + [{"code": "MODEL_SCORE_HIGH", "value": round(prob, 4), "threshold": None}],
                    )
                elif prob >= self.model_scorer.standalone_threshold:
                    pump_hit = RuleHit(
                        "PUMP_SUSPECTED",
                        round(prob, 4),
                        "ml-only-v1",
                        [
                            {
                                "code": "MODEL_SCORE_HIGH",
                                "value": round(prob, 4),
                                "threshold": self.model_scorer.standalone_threshold,
                            }
                        ],
                    )

        if pump_hit is not None:
            self._emit_alert(pump_hit, feats, outputs, model_version=model_version)

        pump_open = self.case_tracker.open_pump_case(
            feats["symbol"], feats["exchange"], feats["window_start_ts_us"]
        )
        dump_hit = evaluate_dump(feats, self.dump_rule, pump_case_open=pump_open)
        if dump_hit is not None:
            self._emit_alert(dump_hit, feats, outputs)

        if self.enable_wash_rule:
            wash_hit = evaluate_wash_trading(
                feats,
                qty_entropy=micro.qty_entropy,
                interval_cv=micro.interval_cv,
                buy_sell_alternation=micro.buy_sell_alternation,
            )
            if wash_hit is not None:
                self._emit_alert(wash_hit, feats, outputs)

        if self.cross_venue_rule is not None:
            self.cross_venue_rule.record_window(feats)
            for target_feats, cv_hit in self.cross_venue_rule.evaluate_window_group(
                feats["symbol"], feats["window_start_ts_us"], feats["window_seconds"]
            ):
                self._emit_alert(cv_hit, target_feats, outputs)
