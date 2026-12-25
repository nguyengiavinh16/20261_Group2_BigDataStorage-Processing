# batch/: lakehouse, labels, graph (owner: R4)

For the proposed [BTC replay experiment](../ml/docs/R5_COMMANDS.md#replay-btc),
set `replay_btc_usd` on the Bronze DAG to include previous-day BTCUSDT
klines for midnight UTC. This does not change existing Silver or Gold pricing.

Streaming lakehouse, quality gate and table maintenance (BAT-15/16/17), case by case: [STREAMING.md](STREAMING.md).

```
batch/
├── ddl/iceberg_tables.sql         # Silver/Gold table definitions = batch contract
├── airflow/                       # DAGs (+ Dockerfile baking them into cg-airflow image)
├── src/cg_batch/
│   ├── spark_session.py           # Iceberg JDBC catalog + S3 config from config/*.yaml   ✅
│   ├── jobs/                      # one module per Spark job (see jobs/__init__.py table)  ⏳
│   ├── sources/                   # pure parsers: binance.vision, OFAC, darklist, pump dataset, EVM ✅
│   ├── tools/                     # host CLI tools (BAT-01 spike, pump candidates)          ✅
│   └── graph/taint.py             # reference taint/hops implementation = spec for Spark   ✅
├── k8s/sparkapplication.template.yaml
├── Dockerfile                     # cg-batch (Spark 3.5)
└── tests/
```

## Lakehouse layout

- **Bronze**: raw files exactly as downloaded / archived, `s3://cg-lake/bronze/...` (see airflow/dags/README.md). Immutable.
- **Silver**: cleaned, typed, deduplicated Iceberg tables `cg.silver.*`.
- **Gold**: features, baselines, graph, risk, evaluation tables `cg.gold.*`.

## Wallet risk formula (v1.1, BAT-09; document every change here)

Reference implementation: `cg_batch/graph/risk.py` (pure) = `cg_batch/graph/spark_graph.py` (Spark, compared in
`tests/test_graph.py`). Parameters: `config/base.yaml` → `graph`.

```
seeds        = wallets with a label in graph.seed_labels valid at the end of as_of (valid_from ≤ T < valid_to)
label_score  = max(confidence of those labels)             ofac 1.0, darklist 0.6, manual 0.8 (labels.confidence)
taint_score  = cg_batch.graph.taint.propagate_taint over USD edges of graph.window_days, decay 0.5, 3 hops;
               seeds = 1.0, exchange wallets receive taint but never pass it on
risk_score   = label_score            if the wallet is a seed   (its taint is 1.0 by definition)
             = taint_score            otherwise
             → min(risk_score, 0.3)   if the wallet is in contracts/reference/exchange_wallets.csv
hops_to_nearest_bad / nearest_bad_address = BFS from the seeds (≤ 3 hops, not through exchange wallets),
               ties → smallest seed address; nearest_bad_source = that seed's most confident bad label source
pagerank, fan_in, fan_out, totals, first/last seen = features for R5's model, NOT in risk_score (v1.1)
```

Why not blend PageRank/fan-in into the score yet: no ground truth on Ethereum to fit weights; BAT-10 measures the
taint part on Elliptic instead. Export: Redis `wallet_risk:<address>` only if risk ≥ 0.1 (TTL 3 days), Mongo
`wallet_risk` if risk ≥ 0.01, `_id` = address (an address the API cannot find has no known risk).

## Sources and spike tools (BAT-01)

What every source really contains (schemas, sizes, pitfalls) is in [docs/source-notes.md](../docs/source-notes.md).
The tools run on the host, from the repo root, with the dev venv:

```bash
export PYTHONPATH=batch/src
# measure local copies in data/raw/bat01/ (+ AWS token_transfers footer, no full download)
python -m cg_batch.tools.source_spike --dir data/raw/bat01 --eth-date 2026-11-20 --out data/raw/bat01/summary.json
# HEAD-check binance.vision for every Binance pump event → contracts/reference/pump_events_candidates.csv
python -m cg_batch.tools.pump_candidates --pump-csv data/raw/bat01/pump_telegram.csv
```

## Local run

R4 only needs MinIO + Postgres (from `make up`) and `make up-batch` (Spark Operator, Airflow). Credentials:
copy `.env.example` to `.env` (host runs), and create the in-cluster secret once from the same values:

```bash
kubectl -n cg-batch create secret generic cg-batch-env \
  --from-literal=CG_STORAGE__ACCESS_KEY=... --from-literal=CG_STORAGE__SECRET_KEY=... \
  --from-literal=CG_POSTGRES__PASSWORD=...
```

### Iceberg tables (BAT-02)

`cg_batch.jobs.apply_ddl` creates every namespace/table of `ddl/iceberg_tables.sql` (`IF NOT EXISTS`, safe to
re-run); `--smoke` also writes, reads and drops a scratch table to prove the S3FileIO + JDBC catalog write path.

```bash
# host, Spark local mode (JDK 17 + `pip install pyspark==3.5.3` in the venv), MinIO/Postgres via NodePorts
PYTHONPATH=batch/src python -m cg_batch.jobs.apply_ddl --smoke
# cluster
make image-batch
kubectl -n cg-batch delete sparkapplication cg-apply-ddl --ignore-not-found
kubectl apply -f batch/k8s/apply-ddl.sparkapplication.yaml
kubectl -n cg-batch logs cg-apply-ddl-driver | grep '"ddl applied"'
```

Verified together (2026-11-23): Spark 3.5.3 / Scala 2.12, Iceberg 1.6.1 (`iceberg-spark-runtime-3.5_2.12` +
`iceberg-aws-bundle`), `hadoop-aws` 3.3.4 + `aws-java-sdk-bundle` 1.12.262, `postgresql` 42.7.3, spark-operator
chart 2.6.0 (service account `spark-operator-spark`). The image bakes these jars (`batch/Dockerfile`, kept in
sync with `spark_session.PACKAGES` by a test); host runs resolve them with Ivy.

Windows host without WSL: Spark needs `winutils.exe` to `chmod` files added with `spark.jars.packages`. Without
it, resolve the jars once (the first run downloads them into `~/.ivy2/jars` before failing), then put them on
the driver classpath instead, in `.env`:

```
CG_SPARK__JARS_PACKAGES=false
CG_SPARK__DRIVER_EXTRA_CLASSPATH=C:/Users/<you>/.ivy2/jars/*
```

Small system drive: `CG_SPARK__IVY_DIR` (where Ivy downloads the jars, default `~/.ivy2`) and
`CG_SPARK__LOCAL_DIR` (Spark scratch + JVM temp, default `%TEMP%`) move host-run files elsewhere, e.g.
`D:/DevCache/ivy2` and `D:/DevCache/tmp/spark`; then the classpath above becomes `D:/DevCache/ivy2/jars/*`.

### Bronze ingestion DAG (BAT-03)

`airflow/dags/binance_vision_daily.py` wires `cg_batch.bronze`: plan (watchlist × run date, or explicit
symbols/dates, or pump events = pump day + `detector.baseline_days` before it) → download each day file,
verify `.CHECKSUM`, upload to `bronze/binance_vision/spot/trades/<SYMBOL>/<date>.zip` with `sha256` metadata →
summarize. Same sha256 already in Bronze → `skipped` (incremental, idempotent); a different sha256 →
`conflict` (never overwritten, fails the run); no file on binance.vision → `missing`. `data_budget` is enforced
unless the run sets `allow_over_budget`.

```bash
make image-airflow
helm upgrade --install airflow apache-airflow/airflow --version 1.16.0 -n cg-batch \
  -f infra/helm-values/airflow.local.yaml -f batch/airflow/airflow.cg-env.local.yaml --timeout 15m --wait
kubectl -n cg-batch exec airflow-scheduler-0 -c scheduler -- airflow dags unpause binance_vision_daily
# evaluation shortlist (8 events × 8 days, 0.94 MB) — over the 7-day budget on purpose:
kubectl -n cg-batch exec airflow-scheduler-0 -c scheduler -- airflow dags trigger binance_vision_daily \
  --conf '{"pump_ids": ["GTO-BTC:binance:1604419200000000"], "allow_over_budget": true}'
```

### Bronze → Silver trades (BAT-04)

`jobs/bronze_to_silver_trades.py` takes `--date` (repeatable) and optional `--symbol`; the DAG task
`silver_trades` submits it as a SparkApplication (`cg_batch.spark_k8s`) with the days and symbols of the trade
files the run has in Bronze, and waits for it. Per run:

1. `klines_1m` files of those days → `silver.minute_price` (MERGE on asset + minute). The Bronze step fetches
   `<QUOTE>USDT` 1-minute klines for every non-USD pair (all pump pairs are `SYM/BTC`), ~74 KB per day.
2. Trades files (+ the Kafka archive `bronze/kafka/canonical.trades.v1/dt=<day>/` once ING-08 writes it) →
   `cg_batch.silver` in `mapInPandas` → dedup on `event_id` → `MERGE INTO silver.trades`. `quote_qty_usd` =
   `quote_qty` × the quote's USD price of the same minute; a row stored before its price existed gets it
   filled in on the next run, nothing else is ever updated.
3. The MERGE goes to an Iceberg branch; the same rows are MERGEd into `main` only if `cg_batch.audit` finds nothing (BAT-16,
   thresholds in `config/base.yaml` → `quality_gate`). Otherwise the job fails and readers keep the old data.
4. One JSON log line `silver trades merged` with per-day/source counts (`records_in`, `records_valid`,
   `rejected` by reason, `usd_missing`), `duplicates_in_batch`, `already_in_silver`, `inserted`.

```bash
# host (Spark local mode; .env as for BAT-02)
PYTHONPATH=batch/src python -m cg_batch.jobs.bronze_to_silver_trades --date 2020-11-03 --symbol GTOBTC
# cluster, once: Airflow may create SparkApplications in cg-batch
kubectl apply -f batch/k8s/airflow-spark-submit.rbac.yaml
make image-batch image-airflow
kubectl -n cg-batch rollout restart statefulset/airflow-scheduler deployment/airflow-webserver
# a full run without unpausing the DAG (a paused DAG does not download anything on its own)
kubectl -n cg-batch exec airflow-scheduler-0 -c scheduler -- airflow dags test binance_vision_daily 2026-11-23 \
  -c '{"pump_ids": ["GTO-BTC:binance:1604419200000000"], "allow_over_budget": true}'
kubectl -n cg-batch get sparkapplication
```

Verified (2026-11-23, GTO-BTC pump, 8 days): host run inserted 5,132 trades (no klines yet → all
`usd_missing`); the DAG run then uploaded the 8 BTCUSDT klines files (588,813 bytes), skipped the 8 trades
files, merged 11,520 BTC minute prices and re-merged the trades: 0 inserted, 5,132 already in Silver,
`quote_qty_usd` filled for all of them (GTO ≈ $0.0055; pump day $164k vs $12k–$72k on baseline days).

### Gold features + baselines (BAT-05)

`jobs/gold_symbol_features.py --date D [--symbol S] [--export-as-of D']`, task `gold_features` of
`binance_vision_daily`. Features per 60 s window are `cryptoguard_common.features.window_features` (the detector's
function) for every exchange and for `ALL`; the baseline of day D uses the `detector.baseline_days` before D, with
quiet minutes counted as 0 USD and minutes with unknown USD left out; `volume_z` = shared `volume_zscore`. Both
gold tables are MERGEd. `--export-as-of` writes `baseline:<symbol>:<exchange>:<hour>` to Redis (TTL 3 days):
D+1 on a scheduled run (what the live detector needs tomorrow), the pump day for a single-pump replay.

### Pump models on Gold (MLS-08/MLS-09)
`tools/pump_history.py` turns the binance.vision files of the labelled pumps into Gold-shaped training rows (local
tool, nothing is written to the lakehouse). Upload its output with `ground_truth.csv` to one MinIO folder below
`tmp/ml/`, the ML area the `cg-batch` user may write.

`ml_retrain_daily` → task `compare_models` (`jobs/compare_pump_models.py`) reads that folder (DAG param
`pump_history`; the default `s3a://cg-lake/tmp/ml/pump-history/` ends in `/`, so the newest `YYYY-MM-DD/` subfolder
that holds both files and is not after `as_of` is used: new labels = a new dated folder, no DAG change) and trains logistic regression, isolation forest, random forest, XGBoost and the Spark GBT of the
`train` task; `*_context` models also use the 11 look-back features of `pump_model.py`. All see the same rows, labels
and folds. The best **out-of-fold** event F1 wins; the test period is only reported. Models with too many alerts on
the newest live days are passed over (minutes without a volume baseline are not counted). MLflow experiment and model
`cg-pump-model-gold`: one nested run per candidate, alias `challenger` on the best, `champion` only with
`dry_run=false` and a passed gate. The history does not change by itself: a new model appears when the folder or the
code changes, otherwise the run points at the version that is already registered.

The live detector follows `cg-pump-model-gold@champion` (DET-11, `streaming/detector/README.md`): it keeps 6 h of
minutes per symbol and computes the same look-back online (`cg_ml.scoring.context_vector`, proved equal to
`pump_model.context_features` by `tests/test_context_parity.py`; a change of the features must change both). It
reads the threshold, feature list and cooldown from `decision.json`. `tools/score_pump_model.py` scores Gold rows with a `xgboost_context` winner
(model file + `decision.json`): whole UTC days, starting one day before the first day to score. Not done yet: a
`gold.model_scores` table and a scheduled scoring job.

### Labels (BAT-06)

DAG `labels_refresh` archives `SDN.XML` and the darklist once per day and the pump dataset once per git commit,
then `jobs/labels.py --date D` rebuilds the labels of every source from all Bronze snapshots
(`cg_batch.labels.labels_from_snapshots`: valid_from = first snapshot listing an address, valid_to = first one
without it) and MERGEs `silver.labels` on `label_id`; `gold.pump_cases` comes from
`contracts/reference/pump_events_candidates.csv`.

### On-chain transfers (BAT-07)

DAG `aws_eth_transfers_daily` (manual, `{"dates": ["YYYY-MM-DD"]}`, budget `data_budget.max_eth_days` = 1):
archives ETHUSDT 1m klines of D-1..D, then `jobs/onchain_transfers.py --date D` reads
`s3://aws-public-blockchain/v1.0/eth/token_transfers/date=D/` anonymously (≈ 352 MB, per-bucket s3a settings in
`spark_session.py`), writes the tracked tokens once to `bronze/aws_eth/token_transfers/date=D/`, and turns them
into OnchainTransfer v1 (`cg_batch.onchain`: padded addresses → 20 bytes, decimals, USD as of the block minute
with a 5-minute look-back, WETH priced as ETH, `status = confirmed`) → MERGE `silver.onchain_transfers`.
Native ETH value transfers are not in `token_transfers` (they need `transactions`, 0.8 GB/day): out of budget.

### Wallet graph (BAT-08/09)

`jobs/wallet_graph.py --date D [--no-export]`, task `wallet_graph` after `silver_onchain`: overwrites the D
partition of `gold.wallet_edges` and `gold.wallet_risk` (formula above), then exports to Redis and Mongo.
Iterative DataFrame joins, no GraphFrames (extra jar not in the image; 3 + 10 rounds are plain joins).

### Exchange wallets (BAT-13)

`contracts/reference/exchange_wallets.csv`: every row cites a public `source_url` pinned to a commit. Rows are
generated, never typed: `python -m cg_batch.tools.exchange_wallets --file <adapter.js> --exchange okx
--source-url <url>` copies the `ethereum.owners` literal of a DefiLlama-Adapters CEX file (sources in
docs/source-notes.md §7). The wallet_graph job loads them (taint stop, risk cap) and writes
`exchange_wallet:<address>` = exchange to Redis (no TTL).

### Data quality (BAT-14)

`jobs/data_quality.py --date D`, DAG `data_quality_daily`: one `gold.data_quality_daily` row per (dt, source),
recomputed from Bronze with the same parsers as the Silver jobs, so a re-run gives the same row. Column
definitions per source are in the `cg_batch/quality.py` docstring (shared with R2 and R5):
`binance_vision`, `binance_vision_klines_1m`, `live`, `aws_eth`, plus `dlq_count` from `bronze/kafka/dlq.*`.

### Elliptic validation (BAT-10)

`python -m cg_batch.graph.elliptic --dir data/raw/elliptic --out data/raw/elliptic/report.json` after
downloading the Kaggle dataset by hand (login needed; only `elliptic_txs_classes.csv`, `elliptic_txs_edgelist.csv`
and the first two columns of `elliptic_txs_features.csv` are read). Per time step, 30 % of the illicit
transactions are revealed as seeds; taint, hops, degree and random scores of the other labelled transactions are
compared by ROC AUC and precision@k.

Results (2026-11-30, Kaggle download: 46,564 labelled transactions, 4,545 illicit, 234,355 edges, 48 usable
time steps, reveal 30 %, 5 repeats, decay 0.5; reports in `data/raw/elliptic/report_<direction>_<hops>.json`,
not committed). Coverage = share of hidden illicit transactions with taint > 0.

| Setup | Coverage | taint AUC / P@k | hops | degree | random |
|---|---|---|---|---|---|
| **forward, 3 hops** (= production) | 0.109 | **0.549** / 0.187 | 0.549 / 0.187 | 0.380 / 0.036 | 0.501 / 0.143 |
| reverse, 3 | 0.115 | 0.548 / 0.191 | 0.547 / 0.191 | 0.380 / 0.036 | 0.501 / 0.143 |
| forward, 6 | 0.129 | 0.559 / 0.203 | 0.558 / 0.203 | 0.380 / 0.036 | 0.501 / 0.143 |
| both, 3 | 0.682 | **0.788** / 0.604 | 0.769 / 0.523 | 0.380 / 0.036 | 0.501 / 0.143 |
| both, 6 | 0.912 | **0.838** / 0.611 | 0.788 / 0.523 | 0.380 / 0.036 | 0.501 / 0.143 |

Reading: taint always beats degree and random, and beats plain hops once it can reach the nodes (USD-share
weighting helps). Following money downstream only reaches ~11 % of the hidden illicit nodes: in Elliptic the
illicit transactions are linked in both directions. Production stays downstream (the meaning of "received dirty
money"); proposal for v1.2 (needs R3/R5 review): add an upstream exposure score (reverse taint) as a separate
feature/reason instead of mixing it into risk_score. Elliptic is Bitcoin (transaction graph), Ethereum is an
account graph, so these numbers validate the algorithm, not the Ethereum risk scores themselves.
