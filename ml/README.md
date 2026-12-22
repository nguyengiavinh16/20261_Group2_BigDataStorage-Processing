# ML · Training and evaluation (R5)

`ml/` owns training data, models, the model registry and evaluation. `serving/` owns Kafka → Mongo, the API and the UI. The API never retrains models.

| Task | Start here |
|---|---|
| Retrain following the Spark MLlib guide | [Retrain workflow (Vietnamese)](docs/MLLIB_RETRAIN.md) |
| Run MLS-01 → MLS-10 | [R5 command reference (Vietnamese)](docs/R5_COMMANDS.md) |
| O6 protocol and metrics | [Evaluation protocol (Vietnamese)](docs/EVALUATION_PROTOCOL.md) |
| IsolationForest/XGBoost and the one-day demo | [Sklearn training (Vietnamese)](docs/SKLEARN_TRAINING.md) |
| Model handoff to R3 | [Model interface (Vietnamese)](docs/MODEL_INTERFACE.md) |
| Run the API/dashboard | [Serving](../serving/README.md) |

```text
ml/
├── src/cg_ml/
│   ├── evaluation/   # O6, events, reports and smoke tests
│   ├── training/     # IsolationForest/XGBoost, readiness and export
│   ├── mllib/        # features, labels, holdout, scoring, gate and comparison
│   └── jobs/         # Spark jobs wiring the I/O
├── tests/            # logic, contract, Spark and registry tests
├── config/           # R5-specific parameters, overridable with CG_*
├── scripts/          # collector and local retrain launchers
├── docs/             # guides, protocol and status
├── evaluation/       # candidate event CSVs; paths kept stable for consumers
├── reports/          # saved reports/slides and evidence
├── k8s/              # SparkApplication
└── .artifacts/       # new run outputs, SQLite, models and imported ZIPs; git-ignored
```

## Retrain on an existing snapshot

From the repo root, using Python 3.11, JDK 17 and the requirements listed in the [command reference (Vietnamese)](docs/R5_COMMANDS.md):

```bash
bash ml/scripts/retrain-local.sh data/r5
```

The script picks the last day of the snapshot, trains GBT/KMeans and compares IsolationForest/XGBoost on the same holdout. Results, the registry and models are written to a dedicated `ml/.artifacts/retrain-*` directory; the script prints its path at the top of the log.
Each run uses its own local registry so earlier evidence is preserved. `--dry-run` still creates a GBT challenger; a local snapshot never replaces the champion.

Run the live collector on unlabelled data (no registry needed):

```bash
bash ml/scripts/run-collector.sh data/r5 forest
# With Java 17: replace forest with spark or both.
```

The Dockerfile and package paths are kept unchanged so the R1 build integration keeps working.

## Replay evaluation (MLS-06)

Strict USD filtering remains the default. The [BTC experiment (Vietnamese)](docs/R5_COMMANDS.md#replay-btc)
requires an R2 manifest and features reconciled against the same run, and writes a separate report
while [ADR-0010](../docs/decisions/ADR-0010-btc-replay.md) is pending approval.

## Checks

```bash
PYTHONPATH=libs/common/src .venv/bin/python -m pytest -q ml/tests
.venv/bin/python -m ruff check ml serving
.venv/bin/python -m ruff format --check ml serving
```

Spark tests require Java 17. `make lint test` is the mandatory repo-wide check; failures outside R5 are for their owners to fix.
The protocol still needs R3/R4 sign-off. Adequate model quality and running on kind are separate criteria and do not follow from code/tests passing.
