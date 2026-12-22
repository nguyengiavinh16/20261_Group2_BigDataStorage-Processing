#!/usr/bin/env bash
# MLS-08 · Usage: bash ml/scripts/run-collector.sh [data-root] [forest|spark|both]
set -euo pipefail
cd "$(dirname "$0")/../.."
root="${1:-data}"
mode="${2:-forest}"
case "$mode" in
    forest|spark|both) ;;
    *) echo 'Choose forest, spark or both.' >&2; exit 2 ;;
esac
if [[ -x .venv/bin/python ]]; then
    python_bin="$PWD/.venv/bin/python"
else
    python_bin="$(command -v python3)"
fi
export PYTHONPATH="$PWD/ml/src:$PWD/libs/common/src:$PWD/batch/src:$PWD/streaming/detector/src:$PWD/ingest/src${PYTHONPATH:+:$PYTHONPATH}"
export CG_PROFILE=local PYSPARK_PYTHON="$python_bin"
if [[ ! -f "$root/gold/symbol_features_1m.parquet" ]]; then
    echo "Missing $root/gold/symbol_features_1m.parquet. Pass the directory containing gold/." >&2
    exit 1
fi
mkdir -p ml/.artifacts
out="$(mktemp -d ml/.artifacts/collector-XXXXXXXX)"
echo "Results in $out"
"$python_bin" -m cg_ml.training.export_gold --data-dir "$root" --source live --out-dir "$out"
if [[ "$mode" != spark ]]; then
    "$python_bin" -m cg_ml.training.check_data --features "$out/gold_features.parquet" --source live
    "$python_bin" -m cg_ml.training.train --features "$out/gold_features.parquet" --source live \
        --run-id "$(basename "$out")" --out "$out/forest.json" --no-mlflow
fi
if [[ "$mode" != forest ]]; then
    as_of="$("$python_bin" - "$out/gold_features.parquet" <<'PY'
import sys
import pandas as pd
ts = pd.read_parquet(sys.argv[1], columns=["window_start_ts_us"]).window_start_ts_us
print(pd.to_datetime(ts.max(), unit="us", utc=True).date())
PY
)"
    "$python_bin" -m cg_ml.jobs.train_mllib --data-dir "$root" --as-of "$as_of" \
        --live-only --scores-out "$out/kmeans.scores.csv" --no-mlflow | tee "$out/kmeans.json"
fi
