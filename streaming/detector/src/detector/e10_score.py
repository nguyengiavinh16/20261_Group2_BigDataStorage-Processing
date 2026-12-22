"""Bounded E-10 price, volume and taker-buy score for closed one-minute bars."""

from dataclasses import dataclass
from math import isclose, isfinite

from detector.baseline import ScoredFeature
from detector.rules import RuleHit, _reason


@dataclass(frozen=True)
class ScoreSettings:
    price_weight: float
    volume_weight: float
    buy_weight: float
    price_cap: float
    volume_cap: float
    minimum: float

    def __post_init__(self):
        weights = (self.price_weight, self.volume_weight, self.buy_weight)
        for x in (*weights, self.price_cap, self.volume_cap, self.minimum):
            if type(x) not in (float, int) or not isfinite(x) or x <= 0:
                raise ValueError("E-10 score parameters must be positive and finite")
        if not isclose(sum(weights), 1.0) or self.minimum > 1:
            raise ValueError("E-10 weights must sum to one and minimum must be at most one")
        if min(self.price_cap, self.volume_cap) < 1:
            raise ValueError("E-10 caps must be at least one times their gates")


def weighted_pump(scored: ScoredFeature, rule: dict, cfg: ScoreSettings) -> RuleHit | None:
    """Require positive buy imbalance but let strong price and volume offset a weak one."""
    f = scored.feature
    z, change, buy = f.get("volume_z"), f["price_change_pct"], f.get("taker_buy_ratio")
    z_min, price_min = rule["volume_z_min"], rule["price_change_pct_min"]
    buy_target = rule["taker_buy_ratio_min"]
    if (
        not scored.baseline_source
        or not f["is_complete"]
        or f["volume_usd"] is None
        or f["trade_count"] < rule["min_trades"]
        or any(v is None or not isfinite(v) for v in (z, change, buy))
        or z < z_min
        or change < price_min
        or not 0.5 < buy <= 1
    ):
        return None
    volume = cfg.volume_weight * min(1.0, z / (z_min * cfg.volume_cap))
    price = cfg.price_weight * min(1.0, change / (price_min * cfg.price_cap))
    pressure = cfg.buy_weight * min(1.0, (buy - 0.5) / (buy_target - 0.5))
    score = min(1.0, volume + price + pressure)
    if score < cfg.minimum:
        return None
    return RuleHit(
        alert_type="PUMP_SUSPECTED",
        risk_score=round(score, 4),
        rule_version=rule["version"],
        baseline_source=scored.baseline_source,
        reasons=[
            _reason("VOLUME_Z_HIGH", round(z, 3), z_min, f"Volume contribution {volume:.4f}"),
            _reason("PRICE_SPIKE", round(change, 3), price_min, f"Price contribution {price:.4f}"),
            _reason(
                "TAKER_BUY_DOMINANT",
                round(buy, 4),
                0.5,
                f"Buy share above half, full credit at {buy_target:g}. Contribution {pressure:.4f}. "
                f"Total {score:.4f}, required {cfg.minimum:g}",
            ),
        ],
    )
