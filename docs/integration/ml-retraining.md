# Spark MLlib retraining loop (collected data → retrain → champion)

Status: **scaffold** (R1 platform + R2 synthetic labels done; R4/R5 fill in the marked TODOs).
`make test-mllib` runs the whole job on Spark 3.5.3 in Docker (no cluster, no Java on the host).

```
collectors (R2) → canonical.trades.v1 → Spark streaming (R4) → silver.trades (source=live)
   → gold.symbol_features_1m ─────────────┐
gold.pump_cases (history, R4) ────────────┼─→ Airflow DAG ml_retrain_daily (03:30, R1 wiring)
replay.inject runs (R2): features+labels ─┘        │ SparkApplication, image cg-mltrain:dev
                                                    ▼
             cg_ml.jobs.train_mllib (R5): FEATURE_SQL → Imputer → VectorAssembler → StandardScaler
             → GBTClassifier (weightCol for the rare class) + KMeans on normal windows (anomaly score)
                                                    │ evaluate on the last holdout_days
                                                    ▼
             MLflow model mllib.model_name: alias `challenger` every run;
             alias `champion` only if cg_ml.mllib.spec.decide() passes (and dry_run is off)
                                                    ▼
             TODO(R4): Spark streaming scores gold rows with the `champion` → gold.model_scores / Mongo
```

## What exists

| Piece | Where | Owner | Tested |
|---|---|---|---|
| Labelled synthetic pumps calibrated on collected trades | `ingest/src/replay/inject.py` (`python -m replay.inject`) | R2 | `ingest/tests/test_inject.py` (CI) |
| Features, labels (positive / ambiguous / negative), holdout + purge, event metrics, promotion gate | `ml/src/cg_ml/mllib/spec.py` | R5 | `ml/tests/test_mllib_spec.py` (CI), feature parity with `cg_ml.training.dataset` |
| Spark job: read Gold + synthetic, label by join, GBT + KMeans, MLflow register | `ml/src/cg_ml/jobs/train_mllib.py` | R5 | `ml/tests/test_train_mllib_spark.py` (`make test-mllib`) |
| Parameters (window, bands, GBT/KMeans, gate) | `config/base.yaml` → `mllib` | R5 | `Plan.from_config` test |
| Image `cg-mltrain:dev` = cg-batch + ml/src + mlflow-skinny | `ml/spark.Dockerfile`, `make image-mltrain` | R1 | build |
| Manual run / Airflow DAG | `ml/k8s/train-mllib.sparkapplication.yaml`, `batch/airflow/dags/ml_retrain_daily.py` | R1 | `make validate` (CRD schema) |

## Run it

```bash
make image-batch image-mltrain image-airflow     # or: make app-images
make up-batch up-mlflow                          # Airflow + Spark operator + MLflow
# optional positives on live data (R2): pick one market's canonical trades of >= a few hours
python -m replay.inject --trades live_btc.jsonl --out-dir /tmp/syn1 --run-id syn-20261221 --events 5
mc cp --recursive /tmp/syn1/ cg/cg-lake/tmp/ml/synthetic/syn-20261221/      # cg-batch can read tmp/*
# Airflow → ml_retrain_daily → Trigger with {"synthetic": ["s3a://cg-lake/tmp/ml/synthetic/syn-20261221"]}
# or once by hand:
kubectl apply -f ml/k8s/train-mllib.sparkapplication.yaml
```

MLflow UI: http://localhost:30500 → experiment `cg-pump-mllib` (metrics, gate tags, model versions).

## Rules that keep it honest

- **Live data has no pump labels.** Positives come from historical pump days (`gold.pump_cases`) and from
  synthetic runs. Live days give negatives, the KMeans "normal" model and the false-alerts/day figure.
- **Domains never mix:** an event labels only rows of its own domain (`gold` or one synthetic run), so a
  copied real minute is never both 0 (gold) and 1 (synthetic).
- **No look-ahead:** the holdout is the last `holdout_days`; train rows within `purge_minutes` of it are dropped.
- **No silent promotion:** `dry_run` defaults to true in the DAG and the manual manifest.
- Injected trades carry `trade_id` prefix `inj-`: never use `trade_id` / `ingest_ts_us` as features.

## Open items

- **R5:**
  - Tune the features and parameters. On the synthetic test run the gate correctly blocks the model:
    PR-AUC 0.63, 3/3 events, but 49 false alerts/day.
  - Decide `min_test_events`.
  - Turn `dry_run` off once the gate is trusted.
  - Compare with the sklearn/XGBoost path (same `FEATURE_COLUMNS`).
- **R4:**
  - Add a `source` column (`binance_vision` | `live`) to `gold.symbol_features_1m` so live and history can
    be weighted or filtered.
  - Streaming job that scores with the `champion` (Spark `PipelineModel` from MLflow) and writes
    `gold.model_scores` / Mongo for the dashboard.
- **R3:**
  - If the detector should use the model online, the features are a pure function of one
    `symbol_features_1m` row (`cg_ml.mllib.spec.feature_row`).
- **R1:**
  - Nothing blocking. MLflow artifacts go through the MLflow server.
  - Spark writes its temporary model copy under `s3a://cg-lake/tmp/ml/mlflow-dfs`; `cg-batch` already has `tmp/*`.
