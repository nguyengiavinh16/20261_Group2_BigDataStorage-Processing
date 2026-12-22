# R5 Serving — MLS-02/03/04/05/07/10

[Full R5 command reference (Vietnamese)](../ml/docs/R5_COMMANDS.md).

Integration notes with R3: `/metrics` keeps the shared counters in `obs.py` and adds model/retraining
snapshots alongside O5/O7, without registering duplicate Prometheus metrics. `/retraining/runs` returns
a bounded list and omits large report fields. Limits and the Grafana model link live in `serving/config/local.yaml`;
override them with `CG_SERVING__*`. The model page in the UI is kept.

FastAPI API, Kafka → Mongo sink, JavaScript/SVG dashboard and the O5/O7 Grafana dashboard.
Design: [API.md (Vietnamese)](API.md), [decisions and wireframes (Vietnamese)](dashboard/DECISIONS.md).

## Quick look at the bundled data

Run from the repo root with Python 3.11:

```bash
.venv/bin/pip install -r ml/requirements.txt -r serving/requirements-local.txt
bash serving/run-local.sh --data-dir data --port 8000
```

Open <http://localhost:8000/ui/index.html?mode=replay&replay_run_id=r5-attached-gold-v1#/model>.
The **ML model** page connects the MLS-08 model stored in MLflow to the dashboard: KPIs, price/volume,
XGBoost/IsolationForest scores and thresholds, score distribution, model agreement, UTC hourly heatmap,
USD volume, taker buy ratio, metrics compared with the rules, SHAP and the training data split.
The symbol/time filters only affect the replay charts; KPIs and training metrics keep their recorded scope.
**Overview** uses the time range of the latest replay when viewing history.

The default model is read from `local_model_tracking_uri`, `local_model_name` and `local_model_version`
in `serving/config/local.yaml`; override with `CG_SERVING__*`. A `null` version selects the latest
version at startup and then pins it for the whole session. Nothing is trained or downloaded automatically.
If no registry/artifact is available, the UI reports that no model is loaded; `--no-model` runs the replay with rules only.
The one-day model is explicitly labelled an **in-sample diagnostic**, not an independent evaluation.
With the currently bundled Gold data, GTO-BTC prices are quoted in BTC; `volume_usd` is the USD value converted from Gold.

Change the port only if needed: `bash serving/run-local.sh --port 8010`.
Select **Cases** to open the GTO-BTC case with ±30 minutes of price/volume and the alert reasons.
Select **Data quality** to view O7 by day/source. The wallet lookup accepts addresses from `data/gold/wallet_risk_preview.csv`.
This is an offline demo using mongomock and real Gold data; it is not a Kafka/Flink/kind result.
The run is shown in the UI. Live mode stays empty. Labelled wallets are loaded from the export; no wallets are generated.

`/ui/index.html?demo=1` is a separate mode with synthetic data and its own banner.

## Run on local kind

```bash
make up
make up-serving
make image-serving
kubectl apply -f serving/k8s/local.yaml
kubectl port-forward -n cg-serving svc/cg-api 8000:8000
make seed-samples
```

The image matches the R1 script: `cg-serving:dev`. An init container creates the indexes; two sink deployments
process live and replay independently. All hosts are defined in the ConfigMap and read via `load_config()`.
docker-compose is not used. The Docker daemon and the cluster must be running.

Run each process on the host, using Kafka/Mongo from kind:

```bash
export PYTHONPATH=libs/common/src:serving/src
.venv/bin/python -m cg_serving.mongo_schema
.venv/bin/python -m cg_serving.sink --mode live
# in another terminal:
.venv/bin/uvicorn cg_serving.api:app --port 8000
# replay sink, separate terminal; change the metrics port when on the same host:
CG_SERVING__SINK_METRICS_PORT=8002 .venv/bin/python -m cg_serving.sink --mode replay
```

`--batch N` and `--max-messages N` support bounded test runs. Kafka auto-commit and auto-offset-store
are both disabled; offsets are stored/committed only after a successful Mongo write. Invalid messages are logged and counted.
Alerts are upserted by `_id=alert_id`; cases count the set of alert IDs, so redelivery does not increase the count.

## Mongo and replay

| Live | Replay | Key |
|---|---|---|
| `alerts` | `alerts_replay` | `alert_id` |
| `cases` | `cases_replay` | live: `case_id`; replay: `run_id\|case_id` |
| `symbol_features_recent` | `symbol_features_replay` | symbol/venue/window/time, plus run for replay |

`wallet_risk`, `wallet_edges` and `data_quality_daily` are shared and follow the R4 snapshot. The replay API requires
`mode=replay&replay_run_id=...`; without a mode it reads live data only. Replay never updates live data.
Cases return a stable `case_id` so the dashboard can open the detail view. Features carry a Date `computed_at` with a 7-day TTL.
The replay TTL counts from when the sink receives the feature, so historical data is not deleted immediately.
`computed_at_ts_us` keeps the event contract unchanged.

Load an export into Mongo to test the API independently of the detector:

```bash
PYTHONPATH=libs/common/src:serving/src .venv/bin/python -m cg_serving.load_parquet --dir data/gold
```

This command loads Gold features into the regular serving collection, kept for up to 7 days from load time;
it does not create synthetic alerts. To load **replay/cases** from Gold, use `cg_ml.evaluation.attached --mongo`
(see `ml/README.md`). `wallet_edges` is not loaded by default because the current export has no edges to high-risk wallets;
the `cg_serving.export_edges` CLI handles the Spark export once R4 provides it.

## O5/O7 and monitoring

- UI `#/market`: top symbols by latest volume_z per venue, and a heatmap of mean volume_z by UTC hour.
- UI `#/quality`: valid-record ratio chart and error table by source/day from `gold.data_quality_daily`.
- `/metrics`: API/WS metrics plus Gold snapshots `cg_market_volume_z`, `cg_market_volume_z_hourly`,
  `cg_data_quality_records`. `hour`/`date` are event-time labels; scrape time is not market time.
- The sink exposes `cg_sink_messages_total{topic,result}` and `cg_sink_invalid_total{topic}` on `:8001`.
- R1 enables monitoring, then applies `serving/k8s/service-monitor.yaml`, imports
  `serving/grafana/cryptoguard-r5.json` into Grafana and selects the Prometheus instance scraping the API.
  The JSON has O5 by symbol/venue/hour and O7 by source/day; no new data source plugin is required.
- The O5 endpoint returns at most 20,000 windows (default 10,000); O7 at most 5,000 rows. Responses include `truncated`.
  Metric snapshots use at most 10,000 windows / 1,000 O7 rows to bound local cardinality.

Component defaults are in `serving/config/local.yaml`; `CG_SERVING__*` from the shared
`load_config()` overrides them. These keys are intended to move into the shared config during integration.

## Connect the model to the kind API/Mongo

Once the sink has loaded features for a replay run into Mongo, use a Python environment with MLflow and the
model artifacts to compute scores before display. The command reads the Mongo connection from the local profile:

```bash
export PYTHONPATH=libs/common/src:ml/src:serving/src
.venv/bin/python -m cg_serving.model_replay --run-id <replay_run_id>
```

Open the regular API dashboard with `?mode=replay&replay_run_id=<replay_run_id>#/model`.
The command writes `model_scores_replay` and `model_runs`, replacing earlier results for the same run when re-run;
it does not modify detector alerts. Runs exceeding `model_max_windows` (default 10,000) are rejected to avoid
silent truncation. The API only reads Mongo, so XGBoost/MLflow are not needed in the API image.
Timeline indexes are created by `cg_serving.mongo_schema` like the other collections.
Integrating the model into the live detector (DET-11) still requires coordination with R3; the offline demo creates model alerts
through the sink and groups them into cases, but it is not evidence of a Kafka/Flink/kind run.

## Testing

```bash
make lint test
.venv/bin/ruff check ml serving
.venv/bin/ruff format --check ml serving
.venv/bin/pytest -q ml/tests serving/tests
node --test serving/dashboard/test
.venv/bin/pytest -m integration serving/tests/test_integration.py
```

The integration test requires Mongo on kind. Cluster-free tests cover contracts, idempotency, offset-after-write,
case pipeline parity, HTTP, replay isolation, WebSocket backlog delivery and batches with duplicate timestamps.
Verified in headless Chrome: model page, filters, replay overview and desktop/mobile layout.
Image build and SLA on real Mongo/Kafka are not yet verified.
