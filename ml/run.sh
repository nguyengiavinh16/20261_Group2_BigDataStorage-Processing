#!/usr/bin/env bash
# Run R5 CLIs with the repository's interpreter and sources from any working directory.
set -euo pipefail

CG_RUN_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
CG_RUN_PYTHON="$CG_RUN_ROOT/.venv/bin/python"
if [[ ! -x "$CG_RUN_PYTHON" ]]; then
  printf '%s\n' "Missing $CG_RUN_PYTHON; run make dev-install from the BDS root." >&2
  exit 1
fi

export CG_PROFILE="${CG_PROFILE:-local}"
export PYTHONPATH="$CG_RUN_ROOT/libs/common/src:$CG_RUN_ROOT/ml/src:$CG_RUN_ROOT/streaming/detector/src:$CG_RUN_ROOT/serving/src:$CG_RUN_ROOT/ingest/src:$CG_RUN_ROOT/batch/src${PYTHONPATH:+:$PYTHONPATH}"
cd "$CG_RUN_ROOT"
exec "$CG_RUN_PYTHON" "$@"
