#!/usr/bin/env bash
# Explicit offline demo of the attached export. No service installation or downloads.
set -euo pipefail
CG_TASK_ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$CG_TASK_ROOT"
export PYTHONPATH="$CG_TASK_ROOT/libs/common/src:$CG_TASK_ROOT/ml/src:$CG_TASK_ROOT/serving/src:$CG_TASK_ROOT/streaming/detector/src${PYTHONPATH:+:$PYTHONPATH}"
"$CG_TASK_ROOT/.venv/bin/python" serving/terminal/build.py
exec "$CG_TASK_ROOT/.venv/bin/python" -m cg_serving.local_demo "$@"
