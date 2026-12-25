"""Pure logic of the pump model comparison in ml_retrain_daily (MLS-08): candidates, folds, event scores, choice.

Every candidate sees the same rows, labels and folds. The winner is chosen on OUT-OF-FOLD scores of the days before
the test period. The test period (the last 30 % of the event days) is scored once per candidate, only to report it.
No Spark, S3 or MLflow here: cg_batch.jobs.compare_pump_models does the I/O.
"""

from collections.abc import Callable, Mapping
from dataclasses import dataclass

import numpy as np
import pandas as pd

from cg_batch.pump_model import (
    CONTEXT_FEATURES,
    DAY_US,
    MINUTE_US,
    context_features,
    cooldown_mask,
)

COOLDOWN_MINUTES = 60
TEST_SHARE = 0.3
FOLD_STARTS = (0.4, 0.55, 0.7, 0.85)  # share of the pre-test event days before each validation fold
PURGE_US = 180 * MINUTE_US  # training stops this long before the first scored day


@dataclass(frozen=True)
class Candidate:
    features: tuple[str, ...]
    make: Callable[[np.ndarray], object]  # labels -> unfitted model with fit / predict_proba


class NormalOnlyForest:
    """Isolation Forest behind the classifier interface: fitted on normal minutes only."""

    def __init__(self, n_jobs: int):
        self.n_jobs = n_jobs

    def fit(self, x: pd.DataFrame, y: np.ndarray):
        from sklearn.ensemble import IsolationForest
        from sklearn.impute import SimpleImputer
        from sklearn.pipeline import make_pipeline

        self.pipeline = make_pipeline(
            SimpleImputer(strategy="median", keep_empty_features=True),
            IsolationForest(n_estimators=200, random_state=42, n_jobs=self.n_jobs),
        ).fit(x[y == 0])
        return self

    def predict_proba(self, x: pd.DataFrame) -> np.ndarray:
        score = -self.pipeline.score_samples(x)
        return np.c_[1 - score, score]


def candidates(n_jobs: int = 4) -> dict[str, Candidate]:
    """`*_context` models also see the 11 look-back features, so they need Gold history, not one window."""
    from sklearn.ensemble import RandomForestClassifier
    from sklearn.impute import SimpleImputer
    from sklearn.linear_model import LogisticRegression
    from sklearn.pipeline import make_pipeline
    from sklearn.preprocessing import StandardScaler
    from xgboost import XGBClassifier

    from cg_ml.training.dataset import FEATURE_COLUMNS

    base, context = tuple(FEATURE_COLUMNS), (*FEATURE_COLUMNS, *CONTEXT_FEATURES)

    def impute():
        return SimpleImputer(strategy="median", keep_empty_features=True)

    def forest(_y):
        return make_pipeline(
            impute(),
            RandomForestClassifier(
                n_estimators=300,
                min_samples_leaf=5,
                max_samples=0.4,
                class_weight="balanced_subsample",
                random_state=42,
                n_jobs=n_jobs,
            ),
        )

    def xgboost(depth, trees, rate, child, l2, power):
        def make(y):
            return XGBClassifier(
                n_estimators=trees,
                max_depth=depth,
                learning_rate=rate,
                min_child_weight=child,
                reg_lambda=l2,
                subsample=0.8,
                colsample_bytree=0.8,
                scale_pos_weight=((len(y) - y.sum()) / y.sum()) ** power,
                eval_metric="aucpr",
                random_state=42,
                n_jobs=n_jobs,
            )

        return make

    return {
        "logistic_regression": Candidate(
            base,
            lambda _y: make_pipeline(
                impute(),
                StandardScaler(),
                LogisticRegression(class_weight="balanced", max_iter=1000),
            ),
        ),
        "isolation_forest": Candidate(base, lambda _y: NormalOnlyForest(n_jobs)),
        "random_forest": Candidate(base, forest),
        "random_forest_context": Candidate(context, forest),
        "xgboost": Candidate(base, xgboost(3, 200, 0.05, 2, 1, 1.0)),
        "xgboost_context": Candidate(context, xgboost(4, 400, 0.03, 20, 5, 0.5)),
    }


def features(rows: pd.DataFrame) -> pd.DataFrame:
    """The 7 single-minute features plus the look-back features of prepared rows, same index."""
    from cg_ml.training.dataset import build_features

    context = pd.concat([context_features(g) for _, g in rows.groupby("symbol", sort=False)])
    return build_features(rows).join(context)


@dataclass(frozen=True)
class Benchmark:
    rows: pd.DataFrame  # symbol, window_start_ts_us
    x: pd.DataFrame
    y: np.ndarray  # 1 inside [-2, +10] min of an announcement
    match: np.ndarray  # event number inside [-10, +30] min, else -1
    events: list
    test_start: int

    @classmethod
    def build(cls, gold: pd.DataFrame, events: list, exchange: str = "binance") -> "Benchmark":
        from cg_ml.training import dataset as ds

        rows = ds.prepare(gold, exchange)
        events = sorted(ds.usable_events(rows, events), key=lambda e: (e.start_ts_us, e.event_id))
        days = sorted({e.start_ts_us // DAY_US for e in events})
        if len(days) < 10:
            raise ValueError(f"need at least 10 event days to compare models, got {len(days)}")
        ts, symbol = rows["window_start_ts_us"].to_numpy(), rows["symbol"].to_numpy()
        match = np.full(len(rows), -1)
        for i, e in enumerate(events):
            near = (ts >= e.start_ts_us - ds.MATCH_BEFORE_US) & (
                ts <= e.start_ts_us + ds.MATCH_AFTER_US
            )
            match[near & (symbol == e.symbol)] = i
        return cls(
            rows[["symbol", "window_start_ts_us"]],
            features(rows),
            ds.label_rows(rows, events).to_numpy(),
            match,
            events,
            days[-round(len(days) * TEST_SHARE)] * DAY_US,
        )

    def splits(self) -> list[tuple[np.ndarray, np.ndarray]]:
        """(training rows, scored rows) of each expanding fold, then of the final refit and test period."""
        ts = self.rows["window_start_ts_us"].to_numpy()
        days = sorted({e.start_ts_us // DAY_US for e in self.events})
        days = [d for d in days if d * DAY_US < self.test_start]
        cuts = [days[int(len(days) * f)] * DAY_US for f in FOLD_STARTS] + [self.test_start]
        fit = (self.match < 0) | (self.y == 1)  # the ambiguous band teaches neither class
        out = [
            ((ts < a - PURGE_US) & fit, (ts >= a) & (ts < b))
            for a, b in zip(cuts, cuts[1:], strict=False)
        ]
        # 2 minutes earlier: a pump announced at 00:00 already counts from its first labelled minute.
        return [
            *out,
            ((ts < self.test_start - PURGE_US) & fit, ts >= self.test_start - 2 * MINUTE_US),
        ]

    def evaluate(self, where: np.ndarray, scores: np.ndarray, threshold: float) -> dict:
        """Event-level result of the alerts left after the cooldown. `scores` belong to rows[where]."""
        rows, match = self.rows[where], self.match[where]
        picked = np.flatnonzero(scores >= threshold)
        picked = picked[cooldown_mask(rows.iloc[picked], COOLDOWN_MINUTES)]
        n = len(set(match[match >= 0]))
        detected = len(set(match[picked][match[picked] >= 0]))
        false = int((match[picked] < 0).sum())
        day = rows["window_start_ts_us"] // DAY_US
        coin_days = len(set(zip(rows["symbol"], day, strict=True)))
        recall = detected / n if n else 0.0
        precision = 1 - false / len(picked) if len(picked) else 0.0
        return {
            "events": n,
            "detected": detected,
            "alerts": len(picked),
            "false_alerts": false,
            "recall": recall,
            "precision": precision,
            "f1": 2 * recall * precision / (recall + precision) if detected else 0.0,
            "false_alerts_per_coin_day": false / coin_days,
            "false_alerts_per_day": false / day.nunique(),
        }

    def pr_auc(self, where: np.ndarray, scores: np.ndarray) -> float:
        from sklearn.metrics import average_precision_score

        clear = (self.match[where] < 0) | (self.y[where] == 1)
        return float(average_precision_score(self.y[where][clear], scores[clear]))

    def best_threshold(self, where: np.ndarray, scores: np.ndarray) -> float:
        """Highest event F1 among 50 cuts that flag 3 % to 0.01 % of the minutes. A tie keeps the higher cut."""
        cuts = np.unique(np.quantile(scores, 1 - np.geomspace(0.03, 1e-4, 50)))
        return float(max(cuts, key=lambda q: (self.evaluate(where, scores, q)["f1"], q)))

    def run(self, candidate: Candidate) -> tuple[object, dict]:
        """Out-of-fold scores set the threshold, then one refit on every pre-test day is scored on the test."""

        def fit_score(train, scored):
            model = candidate.make(self.y[train]).fit(self.x.loc[train, columns], self.y[train])
            return model, model.predict_proba(self.x.loc[scored, columns])[:, 1].astype(float)

        columns = list(candidate.features)
        *folds, (train, test) = self.splits()
        oof = np.full(len(self.rows), np.nan)
        for fold_train, scored in folds:
            oof[scored] = fit_score(fold_train, scored)[1]
        seen = ~np.isnan(oof)
        threshold = self.best_threshold(seen, oof[seen])
        model, scores = fit_score(train, test)
        return model, {
            "threshold": threshold,
            "cv": self.evaluate(seen, oof[seen], threshold)
            | {"pr_auc": self.pr_auc(seen, oof[seen])},
            "test": self.evaluate(test, scores, threshold) | {"pr_auc": self.pr_auc(test, scores)},
        }


def live_alerts(
    model, candidate: Candidate, threshold: float, rows: pd.DataFrame, x: pd.DataFrame
) -> int:
    """Alerts after the cooldown on live minutes. No pump is confirmed there, so each one needs a look."""
    scores = model.predict_proba(x[list(candidate.features)])[:, 1]
    return int(cooldown_mask(rows[scores >= threshold], COOLDOWN_MINUTES).sum())


def choose(results: Mapping[str, dict], max_live_per_day: float) -> str:
    """Best out-of-fold F1 (then PR-AUC) among the models that stay quiet enough on live data.

    The test result takes no part. If every model is too noisy the best one is returned and the gate blocks it.
    """
    quiet = {k: r for k, r in results.items() if r.get("live_per_day", 0) <= max_live_per_day}
    pool = quiet or results
    return max(pool, key=lambda k: (pool[k]["cv"]["f1"], pool[k]["cv"]["pr_auc"]))
