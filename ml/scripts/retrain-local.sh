#!/usr/bin/env bash
# MLS-08/09: snapshot -> refit + shared-holdout comparison -> local challenger.
set -euo pipefail
if [[ "${1:-}" == --help || "${1:-}" == -h ]]; then
    echo 'Usage: bash ml/scripts/retrain-local.sh [snapshot-root=data/r5] [as-of=last-UTC-day]'
    echo 'Python 3.11 + Java 17; comparison and dry-run; outputs in ml/.artifacts/retrain-*.'
    exit 0
fi
cd "$(dirname "$0")/../.."
root="${1:-data/r5}"
python_bin="$PWD/.venv/bin/python"
export CG_PROFILE=local
export PYTHONPATH="$PWD/libs/common/src:$PWD/ml/src:$PWD/batch/src:$PWD/ingest/src:$PWD/serving/src:$PWD/streaming/detector/src${PYTHONPATH:+:$PYTHONPATH}"
export PYSPARK_PYTHON="$python_bin" SPARK_LOCAL_IP=127.0.0.1
"$python_bin" -c 'import sys; assert sys.version_info[:2] == (3, 11), "Python 3.11 required"'
if [[ -z "${JAVA_HOME:-}" && "$(uname -s)" == Darwin ]]; then
    if command -v brew >/dev/null 2>&1 && java_prefix="$(brew --prefix openjdk@17 2>/dev/null)"; then
        export JAVA_HOME="$java_prefix/libexec/openjdk.jdk/Contents/Home"
    else
        export JAVA_HOME="$(/usr/libexec/java_home -F -v 17)"
    fi
fi
java_bin="${JAVA_HOME:+$JAVA_HOME/bin/}java"
java_banner="$("$java_bin" -version 2>&1)"
if [[ "$java_banner" != *'version "17.'* ]]; then
    echo 'Set JAVA_HOME to JDK 17 before retraining.' >&2
    exit 1
fi
if [[ ! -f "$root/gold/symbol_features_1m.parquet" || ! -f "$root/gold/pump_cases.parquet" ]]; then
    echo "Expected gold/symbol_features_1m.parquet and gold/pump_cases.parquet in $root" >&2
    exit 1
fi
as_of="${2:-$("$python_bin" - "$root" <<'PY'
import sys
from pathlib import Path
import pandas as pd
from cryptoguard_common.config import load_config
f = pd.read_parquet(Path(sys.argv[1]) / "gold/symbol_features_1m.parquet")
f = f.loc[f.exchange.isin(load_config()["mllib"]["exchanges"]) & f.window_seconds.eq(60) & f.is_complete.eq(True)]
if f.empty:
    raise SystemExit("No complete windows in the configured exchanges")
print(pd.to_datetime(f.window_start_ts_us.max(), unit="us", utc=True).date())
PY
)}"
mkdir -p ml/.artifacts
out="$(mktemp -d ml/.artifacts/retrain-XXXXXXXX)"
export MLFLOW_TRACKING_URI="sqlite:///$PWD/$out/tracking.db"
echo "Results: $out; as_of=$as_of" >&2
echo "MLflow: $MLFLOW_TRACKING_URI" >&2
"$python_bin" - "$out" <<'PY'
import sys
from pathlib import Path
from mlflow import MlflowClient
from cryptoguard_common.config import load_config
out = Path(sys.argv[1]).resolve()
MlflowClient().create_experiment(load_config()["mllib"]["model_name"], artifact_location=(out / "mlruns").as_uri())
PY
"$python_bin" -m cg_ml.jobs.train_mllib --data-dir "$root" --as-of "$as_of" \
    --dry-run --compare-sklearn | tee "$out/result.json"
