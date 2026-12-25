"""Score a Gold features parquet with pump model v2, locally (no Spark, nothing written to the lakehouse).

    PYTHONPATH=batch/src:ml/src python -m cg_batch.tools.score_pump_model --features symbol_features_1m.parquet \
        --model xgboost_v2.json --report xgboost_v2_report.json --out scores.parquet
"""

import argparse
from pathlib import Path

import pandas as pd

from cg_batch.pump_model import PumpModel
from cryptoguard_common.timeutil import us_to_iso


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    for name in ("features", "model", "report", "out"):
        parser.add_argument(f"--{name}", required=True, type=Path)
    args = parser.parse_args(argv)
    scores = PumpModel.load(args.model, args.report).score(pd.read_parquet(args.features))
    args.out.parent.mkdir(parents=True, exist_ok=True)
    scores.to_parquet(args.out, index=False)
    alerts = scores[scores["is_alert"]]
    print(
        f"{len(scores)} windows, {scores['above_threshold'].sum()} above threshold, {len(alerts)} alerts"
    )
    for a in alerts.tail(10).itertuples():
        print(f"{us_to_iso(a.window_start_ts_us)} {a.symbol} score={a.score:.3f}")


if __name__ == "__main__":
    main()
