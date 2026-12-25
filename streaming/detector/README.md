# Streaming detector

## Modular Multi-Branch V2 · R3 local

[Local results](report/V2.vi.md) ·
[Measurements and Kafka offsets](report/V2.local.json) ·
[E-10, recovery, R2 and R5 follow-up](report/V2.next.vi.md) ·
[Event metrics](report/V2.next.json) · [Flink runs](report/V2.next.flink.json)

V1 remains the default. The same job selects one reducer on startup. For a local
trial, follow M12 below to prepare a disposable Kafka broker, the connector JAR,
separate live and replay Redis URLs and cached GVT/GTO inputs. Run from the repo
root with Python 3.11. Use a fresh output path for each trial.

```bash
export PYTHONPATH="$PWD/libs/common/src:$PWD/streaming/detector/src:$PWD/ml/src"
export CG_PROFILE=local CG_DETECTOR__PIPELINE=v2
export CG_DETECTOR__V2__CROSS=true CG_DETECTOR__V2__WASH=true
python -m detector.job --mode replay --replay-run-id "$RUN_ID" --preview
```

Finish producing the selected run first. Remove `--preview` for Kafka output.
Keep separate checkpoints, Redis DBs and replay IDs. Stop V2 before switching
back to `CG_DETECTOR__PIPELINE=v1`. Restore a compatible V1 checkpoint and verify
the input offsets and open cases before resuming. Do not restore V2 case state
as V1. The alert sink remains at-least-once.

### Settings and evidence

The local profile supplies the pump, dump, watermark, case and baseline settings.
The driver merges [R3 experiment defaults](src/detector/v2.yaml) with
`detector.v2` from `load_config()`. Override a leaf with e.g.
`CG_DETECTOR__V2__RULES__CROSS_BOOST=0.04`. No shared profile edit is needed.

| Switch under `CG_DETECTOR__V2__` | Default | Scope |
|---|---|---|
| `ADAPTIVE` | true | Clamp the median plus six MADs of prior scored minute returns to 5% through the static price threshold. Use at least 12 valid minutes in the preceding hour. Fallback on zero MAD, insufficient history or incomplete data. |
| `PRESET` | standard | `e10` uses a 5% price floor, buy ratio ≥ 0.70 and dump ≤ −10%. The adaptive branch can raise the price gate to the configured ceiling. |
| `CROSS` | false | Require price ≥ 1.03× and volume ≥ 2× against a strict majority of other complete venues in that minute. Each venue needs ≥ 3 trades and ≥ 100 USD. At most one boost. |
| `WASH` | false | Check quantity entropy, repeats, alternating sides, narrow price range and volume. Diagnostic only, since public data lacks account IDs. |
| `WALLET` | false | Live only. Read confirmed ETH transfers and Redis wallet data, then freeze the exchange total at the market decision. |
| `MODEL` | false | Load one pinned R5 model at worker startup. Demo artifacts may only contribute to replay. |
| `ALERT_ID_TTL_SECONDS` | 86400 | Reuse the first alert on retry via Redis 7. Zero disables this guard. Preview is read-only. |

Use the standard preset with all five switches off to check V1 parity. The private five-minute context
uses actual side volumes and a time-bounded history keyed by run, symbol and
venue. It never delays a minute, creates a second alert or changes feature JSON.
Revisions replace their own minute. An already emitted alert keeps its original
evidence. Pump decisions with a modified price threshold carry `+mad-v2` and
the actual threshold. Contributing optional rules append their versions.

New metrics include `cg_detector_decisions_total{outcome}` for the first
decision per minute, `cg_detector_signals_total{branch,status}`,
`cg_detector_complete_5m_total`, `cg_detector_revised_features_total`,
`cg_detector_baseline_lookups_total` and the `cg_detector_redis_get_us`
histogram. For a common interval, the cache hit fraction is one minus the GET
count divided by lookups. A failed GET still consumes time. Invalid future
timestamps are rejected before deduplication and event-time assignment using
the processing clock plus the configured watermark tolerance.

#### Recovery and handoff checks

Redis 7 `SET NX GET EX` retains the first complete alert before publication.
The key includes mode, run, venue, symbol, case, window, type and rule/model
versions. A duplicate is sent again with its original UUIDv4 and evidence.
R5 can safely replace the document and count distinct IDs. Observe
`cg_detector_alert_id_reused_total` and `cg_detector_alert_id_errors_total`.
When Redis is unavailable, the entry expires or an entry is invalid, the job
still emits the alert. A new ID and downstream duplicates are then possible.

Run each cohort separately within the local budget. The comparison reads
cached files unless `--download` is requested. Use dedicated test services.

```bash
export CG_DETECTOR_TEST_INDEPENDENT="$HOME/.cache/cg-independent"
for cohort in new1 new2 new3; do
  python -m detector.v2_evaluation --cohort "$cohort" --cache-dir "$CG_DETECTOR_TEST_INDEPENDENT" --download
done
python -m detector.venue_probe
pytest -m integration -qs streaming/detector/tests/test_e10.py
export CG_DETECTOR_TEST_R2_ROOT="$(mktemp -d)"
git archive da9901d ingest/src streaming/normalizer/src config contracts | tar -x -C "$CG_DETECTOR_TEST_R2_ROOT"
CG_DETECTOR_TEST_R2_KAFKA=1 pytest -m integration -qs streaming/detector/tests/test_r2_handoff.py
```

Use the normal R2 Python dependencies for its collectors. The last command
checks recorded packets, a simulated gap, synthetic ETH status changes, missing
BTC conversion on GTO and a bounded two-venue Kafka replay. Run the recovery
test below with `CG_DETECTOR_TEST_R5_SRC` to check the actual R5 case reducer.

#### Optional R5 scoring

Use a trusted R5 checkout with `cg_ml.scoring` on each worker. The plain image
keeps rules only. For the optional image, use BuildKit with the separate R5
source directory. No registry credentials or model artifacts go into the image.

```bash
R5="$(mktemp -d)"
git archive da9901d ml/src ml/mlruns.zip | tar -x -C "$R5"
docker buildx build --target detector-r5 --build-context r5="$R5/ml/src" \
  -f streaming/detector/Dockerfile --load -t cg-detector:r5-local .
```

For local Python use an isolated detector environment with
`streaming/detector/requirements-model.txt` installed. The first test registers
R5's demo booster and logged threshold in temporary SQLite. The second needs a
separate persistent local registry with a demo model, the M12 fixtures and Kafka.

```bash
export PYTHONPATH="$R5/ml/src:$PYTHONPATH"
export CG_DETECTOR_TEST_R5_MLRUNS="$R5/ml/mlruns.zip"
pytest -o pythonpath= -m integration -qs streaming/detector/tests/test_model_scoring.py::test_r5_demo_registry_round_trip
export CG_DETECTOR__V2__MODEL=true CG_DETECTOR__MODEL_EXCHANGE=binance
export CG_MLFLOW__TRACKING_URI="${LOCAL_MLFLOW_URI:?supply local registry URI}"
export CG_DETECTOR__MODEL_VERSION="${R5_PIN:?supply registered name/version}"
CG_DETECTOR_TEST_MODEL_KAFKA=1 pytest -o pythonpath= -m integration -qs streaming/detector/tests/test_model_scoring.py::test_gto_flink_worker_scores_from_registry
```

Use an integer pin such as `cg-pump-model-demo/1` only if that version exists in
the selected registry. Reload by restarting the job.

`cg-pump-model-gold` (R4's `ml_retrain_daily` → `compare_models`) is a look-back
model: 7 single-minute features plus 11 from the 6 hours before. Pin it as
`cg-pump-model-gold/<n>` or follow an alias with `cg-pump-model-gold@champion`;
an alias is checked every `detector.model_reload_seconds` (300) and a failed
check keeps the loaded model. `DetectCases` keeps the last 6 h of complete
minutes per key in state `detector-model-context` (`model_context.py`); the
first 6 h after a fresh start score with unknown (NaN) look-back. Threshold,
features and cooldown come from the run's `decision.json`. With
`detector.v2.model_alerts: true` the model opens a `PUMP_SUSPECTED` alone
(`rule_version` `pump-model-v1`, risk 0.5 at the threshold to 1.0) and the key
stays silent for the cooldown; with it false the model only adds
`MODEL_SCORE_HIGH` to a rule pump, as before. Offline replay runs the same steps. The demo is restricted to
replay. Scoring skips ALL, incomplete minutes and missing inputs. A missing
model or failed inference leaves the rules in effect. Only a qualifying pump
can receive `MODEL_SCORE_HIGH` and `model_version`.

### Repeat the V2 checks

Use two cache directories for the six regression dates and the three DNT
holdout dates. Populate each separately with M12 (`--engine python --event DNT`
for the holdout). The comparison itself performs no downloads. It compares
A-10 and E-10 with the V2 primary, adaptive, cross, wash and combined runs.

```bash
export CG_DETECTOR_TEST_ARCHIVE="$HOME/.cache/cg-historical"
export CG_DETECTOR_TEST_HOLDOUT="$HOME/.cache/cg-dnt"
python -m detector.v2_evaluation --cache-dir "$CG_DETECTOR_TEST_ARCHIVE"
python -m detector.v2_evaluation --holdout --cache-dir "$CG_DETECTOR_TEST_HOLDOUT"
pytest -q streaming/detector/tests
```

For integration, set the M12 test broker and Redis variables as well as
`CG_DETECTOR_TEST_LIVE_REDIS_URL` and `CG_DETECTOR_TEST_LATENCY_REDIS_URL`
to distinct disposable DBs. Start with empty live topics and no other writers.
The tests below reuse the same broker sequentially. Inspect the pytest summary
for skipped prerequisites.

```bash
export CG_DETECTOR_TEST_R5_EXPORTS="$(mktemp -d)"
pytest -q -rs -s -m integration streaming/detector/tests/test_v2_replays.py
pytest -q -rs -s -m integration streaming/detector/tests/test_mode_isolation.py
pytest -q -rs -s -m integration streaming/detector/tests/test_v2_event_time.py
pytest -q -rs -s -m integration streaming/detector/tests/test_v2_recovery.py
pytest -q -rs -s -m integration streaming/detector/tests/test_v2_latency.py
pytest -q -rs -s -m integration streaming/detector/tests/test_signals.py streaming/detector/tests/test_onchain.py
```

The first two commands export captures locally. Do not commit them. To check
the same captures through R5, set `CG_DETECTOR_TEST_R5_SRC` to the unchanged
`serving/src` checkout from `da9901d` and `CG_DETECTOR_TEST_MONGO_URL` to a
disposable loopback MongoDB. Run `pytest -q -s -rs -m integration
streaming/detector/tests/test_v2_serving.py` separately. This creates and
drops a uniquely named test database. The captured-record test calls the
sink writer and FastAPI, while the live Kafka consumer and browser checks
are documented separately in the local results.

## M02 · Kafka input

The source reads the Kafka topic for the selected mode and exposes a PyFlink
DataStream with `record_key`, `record_value`, `source_topic`, `source_partition`
and `source_offset`. Key and value use Kafka's original bytes so the validation
stage can inspect malformed input and retain its source position.

| Mode | Topic | Consumer group | Offsets |
|---|---|---|---|
| `live` | `canonical.trades.v1` | `cg-detector-live` | Start at committed offsets, falling back to the earliest available offsets. Continue tailing. |
| `replay` | `replay.canonical.trades.v1` | `cg-detector-replay` | Start at the earliest available offsets and finish at the end offsets captured at startup. Leave the replay group's offsets untouched. |

For bounded replay, finish producing data before launching the job. Use
`--preview` to print the pipeline output without publishing or committing
Kafka source offsets. The live preview stops on Ctrl+C.

Use the project development environment with the dependencies in
`streaming/requirements.txt`, a compatible Java runtime and a local Kafka
broker. From the repository root on Linux or WSL, set `CG_FLINK_JARS` to the Kafka
connector file URI. The streaming image already carries the connector.

```bash
export CG_FLINK_JARS=file:///absolute/path/to/flink-sql-connector-kafka-3.3.0-1.20.jar
export PYTHONPATH=streaming/detector/src
python -m detector.job --mode replay --preview
```

The integration test writes fixture records to the replay topic. Point it at a
disposable local broker. The test checks the original bytes and Kafka offsets,
including a malformed UTF-8 payload.

```bash
CG_DETECTOR_TEST_KAFKA=localhost:32100 pytest -q -m integration streaming/detector/tests/test_source.py
```

## M03 · Validation and deduplication

Before event-time assignment, the job validates UTF-8 JSON against
`canonical_trade.v1`, checks that the Kafka key equals the trade symbol and
checks the mode against `replay_run_id`. Replay requires a non-empty run ID.
Live accepts an absent or null run ID. Accepted trades retain the original
Kafka record for downstream processing.

Flink keyed state deduplicates live trades by event ID and replay trades by
run ID plus event ID. Replay retains IDs until the bounded scan finishes.
Live TTL defaults to 600 seconds of processing time
from the first accepted record, matching the normalizer's documented window.
Override it with `CG_DETECTOR__DEDUP_TTL_SECONDS`.

Validation failures and duplicates go to the `dlq_record.v1` side stream with
their Kafka coordinates. The preview prints accept or reject status and error type.
Kafka DLQ publishing is part of M09.

Input counters are `cg_detector_input_records_total`,
`cg_detector_accepted_records_total`, `cg_detector_invalid_records_total`
and `cg_detector_duplicate_records_total`.

```bash
pytest -q streaming/detector/tests/test_validation.py
pytest -q -m integration streaming/detector/tests/test_validation.py
```

## M04 · Event-time windows

After M03, Flink assigns event time from `event_ts_us`. Flink receives whole
milliseconds and the trades retain their original microseconds. Windows
are 60-second UTC intervals `[start, end)` keyed by replay run and symbol.
Live snapshots carry trades to M05. Bounded replay keeps only the fields
needed by the feature and signal functions in window state. Each timer
computes the venue and ALL features for one minute and sends only those
results and optional V2 inputs downstream. No raw Kafka payloads or full
trade lists cross that output boundary. Use a fresh replay when switching
from the old window state format. The live state layout is unchanged.

Bounded Kafka replay reads through the end offsets captured at
startup. Periodic watermarks are disabled for replay. The terminal watermark
closes all windows after every partition finishes, so a fast partition cannot
make earlier trades from another partition late. Expect output at the end
and state proportional to the selected trades. Keep the local replay small
and scope it with `--replay-run-id` when the topic contains other runs.

For live input the detector profile controls `watermark_seconds` and
`allowed_lateness_seconds`. An idle watermark subtask stops blocking
active subtasks after 10 seconds by default. Override this with
`CG_DETECTOR__WATERMARK_IDLE_TIMEOUT_SECONDS`.

Flink emits an initial snapshot when the watermark reaches the window
boundary. A trade accepted during allowed lateness triggers an updated
snapshot with its exchange in `late_exchanges` and `is_complete=false`.
These snapshots are provisional. A trade arriving after the grace period
produces one `LATE_EVENT` in the DLQ side stream and increments
`cg_detector_late_events_total`. It can be traced to its original window
using its trade timestamp. Gap detection and how to publish feature
corrections are integration decisions for the subsequent modules.

The job preview includes one `status=window` line for each emitted
snapshot, alongside the accepted and rejected record lines.

## M05 · Venue and ALL features

Each window snapshot produces one `symbol_features_1m.v1` record for each
exchange with trades and one for `ALL`, using the shared
`cryptoguard_common.features.window_features()` helper. ALL uses the raw
trades across venues. For equal event timestamps and trade IDs, the detector
orders ties by exchange and event ID. R4 should use the same tie order for
batch parity.

An exchange with an accepted late trade and the corresponding ALL row have
`is_complete=false`. A later snapshot for the same window uses the same
run, symbol, exchange and window timestamps. Kafka correction handling is
part of M09. M06 fills in baseline fields after feature construction.

The job prints `status=feature` with a nested feature record in live and
replay previews.

### DET-02 · Flink vs Spark feature parity

The [comparison](src/detector/parity.py) checks one replay ID at a time.
It selects the largest Kafka offset for each (symbol, exchange,
window_seconds, window_start_ts_us) within a partition. Ambiguous partitions
or repeated offsets are errors. Missing, extra and duplicate Gold keys fail
parity. Window end, count, completeness and null placement must match
exactly. Every finite number must have absolute error strictly below 1e-9.
Processing timestamps are excluded. Gold omits the Kafka envelope.

The [integration test](tests/test_batch_parity.py) uses R4's
[BAT-05 features_df](https://github.com/nguyengiavinh16/20261_Group2_BigDataStorage-Processing/blob/58935fae93bd3ba440434cd10f9cf6539046529a/batch/src/cg_batch/jobs/gold_symbol_features.py)
in local Spark. Use an unchanged checkout of that revision on a separate
path. In addition to the M12 Kafka, Redis, connector and GVT/GTO cache
settings, provide a second disposable Redis database for the fixture.
Install PySpark 3.5.3, pandas and PyArrow in the test environment. Run
from the repo root under Linux or WSL with Python 3.11 and Java 17.

```bash
export PYTHONPATH="$R4_ROOT/batch/src:$PWD/libs/common/src:$PWD/streaming/detector/src:$PWD/ml/src:${PYTHONPATH:-}"
export CG_DETECTOR_TEST_ARCHIVE="$HOME/.cache/cg-historical"
export CG_DETECTOR_TEST_KAFKA="$CG_KAFKA__BOOTSTRAP_SERVERS"
export CG_DETECTOR_TEST_REDIS_URL="$CG_REDIS__REPLAY_URL"
export CG_DETECTOR_TEST_FIXTURE_REDIS_URL="$FIXTURE_REDIS_URL"
pytest -o pythonpath= -q -rs -s -m integration streaming/detector/tests/test_batch_parity.py
```

The pytest override keeps the local batch skeleton from shadowing the
selected R4 checkout. The test requires cached archives and never downloads
data. It reads Kafka input back to verify IDs and all trade fields, runs
three bounded Flink jobs, then starts Spark. Each printed JSON result
includes the run ID, offsets, differences, examples and numeric errors.

The unmodified GTO replay has 68 windows without an hourly snapshot.
R3 falls back to EMA while Gold keeps both scoring fields null. The test
checks this known discrepancy explicitly and requires full parity for all
other windows. A separate GTO run copies the prior day's 00 UTC snapshot
into the four missing slots for both engines, solely to exercise scoring.
Exclude this controlled run from threshold tuning and O6. See the
[DET-02 findings](report/DET-02.vi.md) for the boundaries of this check.

### DET-05 · Optional E-10 replay experiments

Keep both switches off for the original E-10. To test the combined rule in an
isolated replay, set the following variables before starting the Flink driver.

```bash
export CG_DETECTOR__PIPELINE=v2 CG_DETECTOR__V2__PRESET=e10
export CG_DETECTOR__V2__CROSS=true CG_DETECTOR__V2__WASH=true
export CG_DETECTOR__V2__PEAK=true CG_DETECTOR__V2__SEQUENCE=true
```

Use R4 hourly snapshots in the replay Redis database for the historical arm.
Derive them with `cg_batch.gold.baseline_rows` and `redis_baseline_value` from
prior UTC days with the same FX convention. Keep the snapshot date strictly
before each scored replay day and respect M06 freshness. Use a separate empty
database for the EMA arm. Save the snapshot payload, switches and run ID together.

Either switch selects `pump-v2-e10-context` for the pump rule. The ordinary
E-10 decision takes priority. Additional checks run only on complete, scored
minutes and use the existing trade count, buy and volume gates.

- **Peak** checks the high against the open using at least the original
  configured pump price threshold. Buy share and trade count stop at the first
  high in event order. Volume z-score uses the full minute.
- **Sequence** requires a volume spike in the immediately preceding minute,
  sufficient trades and buy dominance in both minutes, and the same baseline
  source. Current volume must reach its baseline mean and the minute must rise.
  The current close versus the previous open must clear the adaptive price gate.

Both decisions are timestamped at the confirming window. Read each reason's
description for its time span. Evidence retains the actual one-minute feature.
Count unique events separately from repeated windows and the ALL mirror.

### DET-05 · Weighted E-10 trial

The original and context configurations remain available. Select the weighted
trial with these overrides in the same environment for Flink and offline replay.

```bash
export CG_DETECTOR__PIPELINE=v2 CG_DETECTOR__V2__PRESET=e10
export CG_DETECTOR__V2__CROSS=true CG_DETECTOR__V2__WASH=true
export CG_DETECTOR__V2__WEIGHTED=true CG_DETECTOR__V2__PEAK=true
export CG_DETECTOR__V2__SEQUENCE=false CG_DETECTOR__BASELINE__MIN_WINDOWS=180
```

For each symbol, venue and UTC hour, compute R4 Gold statistics from the three
complete UTC days before the snapshot date. Use the same historical quote
conversion as the market replay. Each day contributes up to 60 observations
per hour, including quiet minutes, so a 180-window minimum requires at least
three days. The existing Redis reader falls back to prior-window EMA when the
sample count or freshness check fails. Until warm-up completes, an unavailable
baseline prevents a decision. Inspect the input dates too. Sample count alone
does not establish archive completeness or the number of active minutes.

The weighted rule requires a complete scored minute, the configured minimum
trades, the volume and adaptive price gates, and more buying than selling by
known quantity. The default score is

```text
0.40 * min(1, price_change_pct / (1.5 * effective_price_gate))
+ 0.30 * min(1, volume_z / (3 * volume_z_min))
+ 0.30 * min(1, (buy_share - 0.50) / (e10_buy_ratio - 0.50))
```

The minimum is 0.75 before rounding. Individual contributions appear in the
existing reason descriptions. The buy target for full credit is 0.70. An
unconfirmed minute can still qualify via the existing peak rule. The sequence
check is disabled for this trial. Every pump uses the version
`pump-v2-e10-weighted` with the usual optional suffixes. Dump handling, case
merging and public schemas are unchanged. Repeated alerts in adjacent minutes
are still possible. Report event recall and alert precision separately.

## M06 · Redis baseline and EMA

### DET-03 · Compare three baseline policies

Run from the repository root with the six dates already cached by DET-01.
No downloads or live services are needed. The command writes JSON to stdout.

```bash
export PYTHONPATH="libs/common/src:streaming/detector/src:ml/src:${PYTHONPATH:-}"
export CG_DETECTOR_TEST_ARCHIVE="$HOME/.cache/cg-historical"
python -m detector.baseline_comparison --cache-dir "$CG_DETECTOR_TEST_ARCHIVE"
pytest -q -m integration streaming/detector/tests/test_demo.py::test_cached_baseline_comparison
```

The comparison holds trades, previous-minute FX and rules fixed. It varies
the prior day's hourly snapshots (populated minutes, zero-filled quiet
minutes, or none). Each run starts fresh and can fall back to causal EMA.
Unknown USD minutes stay excluded. Score Binance once and count both
Binance and ALL for missing snapshot diagnostics. See the
[DET-03 results](report/DET-03.vi.md) and [JSON](report/DET-03.results.json).

### Runtime behavior

The detector reads `baseline:<symbol>:<exchange>:<hour>` using the UTC hour
of the window start. It scores volume with the shared `volume_zscore()` helper.
Redis snapshots must contain a finite positive mean, a finite non-negative
standard deviation, at least two windows and a date no more than three days
before the feature window. Replay requires a snapshot from a prior UTC date
because `as_of_date` has day precision. Use `CG_REDIS__REPLAY_URL` for historical
snapshots. Both the replay CLI and the demo honor it. When that key is absent,
replay uses `CG_REDIS__URL` for compatibility with a single disposable Redis.
A blank override fails before the job starts. Live always uses `CG_REDIS__URL`.

Each worker caches up to 512 keys for 60 seconds, separated by replay run.
Redis connection and read timeouts default to 0.25 seconds. If Redis has no
usable snapshot, a Flink keyed EMA uses the previous windows for that
run, symbol and exchange. EMA uses alpha 0.2 and warms up on five windows
with known USD volume. A revision of the latest window replaces its sample
without counting it twice. An older revision can use Redis, while its EMA
score stays null to avoid incorporating later windows.

Feature records keep the existing JSON schema. The preview adds
`baseline_source` and `redis_status` alongside the record. M07 can use the
source when building alert evidence. Without a usable baseline the output
has `volume_z=null`. The associated counters are
`cg_detector_baseline_missing_total` and `cg_detector_redis_errors_total`.

Override the defaults through `CG_DETECTOR__BASELINE__<NAME>` using
`MAX_AGE_DAYS`, `MIN_WINDOWS`, `CACHE_SECONDS`, `CACHE_MAX_ENTRIES`,
`SOCKET_TIMEOUT_SECONDS`, `EMA_ALPHA` or `EMA_MIN_WINDOWS`.

## M07 · Pump and dump rules

`evaluate_scored_feature()` requires a usable M06 baseline and a volume
z-score before it evaluates the rules in `detector.pump_rule` and
`detector.dump_rule`. A dump also requires an open pump case. Hits carry
the configured rule version, risk, reasons and baseline source. A hit
from an incomplete window includes `INCOMPLETE_WINDOW`. When an alert
is built, the baseline source is recorded in `evidence.baseline_source`.

### DET-05 · Compare pump and dump thresholds

Run from the repository root with the GVT/GTO archives from DET-01.
The command checks the cached files and never downloads data. All 15 trials
share the same scored windows. Each starts with empty case state.

```bash
export PYTHONPATH="libs/common/src:streaming/detector/src:ml/src:${PYTHONPATH:-}"
export CG_DETECTOR_TEST_ARCHIVE="$HOME/.cache/cg-historical"
python -m detector.rule_calibration --cache-dir "$CG_DETECTOR_TEST_ARCHIVE"
pytest -q -m integration streaming/detector/tests/test_rule_calibration.py
```

[Trial definitions](demo/thresholds.yaml) inherit the local profile. Each
pump step changes one threshold relative to its parent. A-10 uses the
original profile. E-10 lowers both pump thresholds in two steps and keeps
the original dump threshold. No trial modifies the running detector.

For the six bounded replays, also set `CG_DETECTOR_TEST_KAFKA`,
`CG_DETECTOR_TEST_REDIS_URL` and `CG_FLINK_JARS` as in DET-01. Use an
isolated replay Redis database and dedicated replay topics with no other
writers. The test sets rule overrides only for each test and its Flink
subprocess. Each `DET05_RESULT` line contains one run, its offset ranges,
raw alerts and the result of comparing all records with offline Python.

```bash
pytest -q -s -rs -m integration streaming/detector/tests/test_calibration_flink.py
```

[Calibration report](report/DET-05.vi.md) · [15 trials](report/DET-05.results.json) ·
[Kafka/Flink evidence](report/DET-05.flink.json)

## M08 · Pump and dump cases

Flink keeps case state per replay run, symbol and exchange. Live input
has no run ID. Venue alerts and `ALL` alerts have separate cases. The
first pump window supplies the ID `<symbol>:<exchange>:<first_window_start_ts_us>`.
A dump joins an open case when its window starts at most
`detector.case_merge_minutes` after the end of the last alert window.
Each alert extends that interval. A pump beyond the interval starts a new case.

The case timer uses event time and keeps state through the end and
allowed lateness of the last eligible window. Live state also has a fallback
processing-time TTL of at least 24 hours since its last update.
The managed state and event-time timers can be snapshotted with the
Flink job. Deployment and durable checkpoint storage are part of M11.

The detector emits the first alert per window and key. A revision of
the latest window can trigger its first alert. Older windows and windows
that already alerted still produce features on revision.

In preview mode, live and replay print `status=alert` with a nested
`alert.v1` record.

```bash
pytest -q streaming/detector/tests/test_cases.py
pytest -q -m integration streaming/detector/tests/test_cases.py
```

### DET-08 · Simulate risky inflows into an exchange

Run from the repository root with the common and detector packages on the
Python path. The simulation reads local contract samples and supplies both
Redis keys from memory. Only the integration tests require PyFlink and Java.

```bash
PYTHONPATH=libs/common/src:streaming/detector/src python -m detector.inflow_simulation
pytest -q streaming/detector/tests/test_onchain.py streaming/detector/tests/test_wallet_lookup.py
pytest -q -m integration streaming/detector/tests/test_onchain.py
```

Each bounded run evaluates one market window end T and one decision time.
Confirmed transfers in [T − N minutes, T) contribute once per event ID.
Retractions cancel the original USD on the original exchange. The Flink
adapter counts outcomes in `cg_detector_inflow_transfers_total` by status
and joins the final exchange totals at the end of the bounded inputs.
Only a matching venue pump can gain `RISKY_INFLOW_TO_EXCHANGE`. The reason
cannot identify an asset purchase. Case assignment and the feature schema
stay unchanged.

The test settings in `inflow_simulation.py` apply only to the experiment.
In V2 live mode `CG_DETECTOR__V2__WALLET=true` adds a second Kafka source
for `canonical.onchain_transfers.v1` to the same job. Replay never subscribes.
Configure `CG_DETECTOR__V2__INFLOW__THRESHOLD_USD` and related leaves in
[v2.yaml](src/detector/v2.yaml). The defaults are experimental. Redis eligibility
is checked on receipt of confirmation. Only deltas received by the time of
the decision can contribute. A retraction changes later totals without editing
an emitted alert. Records delayed beyond the retained interval can be missed.
The feature output stays independent. To test both the bounded retraction
fixture and a Kafka pump, use a fresh disposable ETH topic and Redis DB with
`CG_DETECTOR_TEST_ETH_KAFKA=1 pytest -m integration -qs streaming/detector/tests/test_live_inflow.py`.
See the [experiment report](report/DET-08.vi.md) and
[off/on alerts](report/DET-08.results.json) for assumptions and limitations.

## M09 · Kafka outputs

Publishing is the default for `python -m detector.job --mode live` and
`python -m detector.job --mode replay`. Create the topics from the
project registry before starting the job.

| Payload | Live topic | Replay topic | Kafka key |
|---|---|---|---|
| `symbol_features_1m.v1` | `features.symbol_1m.v1` | `replay.features.symbol_1m.v1` | `symbol` |
| `alert.v1` | `alerts.v1` | `replay.alerts.v1` | `case_id` |
| `dlq_record.v1` | `dlq.detector.v1` | Local rejection log | `source_topic` |

Live DLQ includes input validation, duplicate and expired-window errors.
It preserves the original topic, partition, offset and bounded raw payload
preview. Replay rejection lines include the input coordinates and error
type. A replay DLQ topic requires coordination with R2 and R4.

Flink publishes with at-least-once delivery and checkpoints every
`flink.checkpoint_interval_seconds`. Live can commit Kafka source offsets on
completed checkpoints. Replay leaves its group offsets untouched. A
restart can publish a record again when the broker accepted it after
the last completed checkpoint. Durable checkpoint storage and deployment
recovery are part of M11.

For a standalone local replay without configured checkpoint storage, the
embedded Flink cluster writes checkpoints to a temporary directory to avoid
the in-memory 5 MiB per-state limit. The directory supports task restarts
within the job and is removed when the job exits. Cluster deployments retain
their own checkpoint configuration. Start a fresh replay after upgrading
from the TTL-based replay state. Live state names are unchanged.

The local recovery check restored a checkpoint taken after the pump and
then replayed the dump that Kafka had already received. The consumer saw
one pump and two deliveries of the dump, with the same case and window and
different alert UUIDs.

Kafka values contain the full contract payload. Feature corrections are
appended with the same window identity `(run ID, symbol, exchange, window start)`.
For comparing alerts across attempts, use `(run ID, case ID, alert type, window start)`
because rebuilding an alert generates a new UUID. R5 needs to apply the
feature update and alert deduplication policy when storing these records.

Run the replay integration test against disposable Kafka and Redis
instances with the replay input and output topics created:

```bash
CG_DETECTOR_TEST_KAFKA=localhost:32100 \
CG_DETECTOR_TEST_REDIS_URL=redis://localhost:30379/0 \
pytest -q -m integration streaming/detector/tests/test_outputs.py
```

### DET-06/07 · Case lifetime, restart and mode isolation

Use the [local recovery report](report/DET-06-07.vi.md) for the observed
case IDs, offsets, timing and pending kind checks. From the repository root
with Python 3.11, the common library and detector sources on the Python path,
run the boundary checks first. The second command requires PyFlink and Java.

```bash
export PYTHONPATH=libs/common/src:streaming/detector/src
pytest -q streaming/detector/tests/{test_cases,test_validation,test_source,test_outputs}.py
pytest -q -s -m integration streaming/detector/tests/{test_cases,test_case_recovery,test_validation}.py
```

The recovery test uses a temporary filesystem checkpoint and injects a
single failure into a bounded local job. A traceback containing
`DET-06/07 synthetic failure` is expected. Only the Binance pump is retried.
The ALL dump therefore requires the original case to survive recovery.

For the Kafka isolation test, use a disposable broker with an empty live
trade topic, both trade inputs and all five outputs in the M09 table.
Provide two separate test Redis databases and the Kafka SQL connector JAR.
The test publishes **synthetic records on the live topic** of that broker.
Use a fresh broker for each run. It leaves the group's existing services
out of the test when pointed at the dedicated local endpoints below.

```bash
export CG_FLINK_JARS="file:///absolute/path/to/flink-sql-connector-kafka.jar"
export CG_DETECTOR_TEST_KAFKA=127.0.0.1:32128
export CG_DETECTOR_TEST_LIVE_REDIS_URL=redis://127.0.0.1:30388/0
export CG_DETECTOR_TEST_REDIS_URL=redis://127.0.0.1:30388/1
pytest -q -s -m integration streaming/detector/tests/test_mode_isolation.py
```

Both replay batches are published before the first job. Select one run
with `--replay-run-id` or `CG_REPLAY_RUN_ID` when a topic holds multiple
histories, so unrelated timestamps cannot advance its watermark.
The test checks all partition deltas, schema, key, run ID and baseline
values. It stops its unbounded live job after the checkpoint commits
the input offsets. The live test clock trade leaves its own window open.

For a cluster run, coordinate Redis configuration with R1. The checked-in
manifests use separate state prefixes but currently point to the same
Redis DB. Set a dedicated replay URL before loading historical baselines.

## M10 · Metrics and diagnostics

| Metric suffix | Meaning |
|---|---|
| `cg_detector_windows_total{exchange}` | First observation of each populated window per run, symbol and exchange, including `ALL`. Late feature corrections keep the same window count. |
| `cg_detector_alerts_total{alert_type,severity}` | Alerts built by the detector in live or replay. |
| `cg_detector_late_events_total` | Source trades sent to DLQ after window expiry. One trade counts once before the venue and ALL feature branches. |
| `cg_detector_baseline_missing_total` | Scored feature snapshots without a usable Redis or EMA baseline. |
| `cg_detector_redis_errors_total` | Failed Redis baseline requests, including timeouts. |
| `cg_detector_latency_ms` | Live window-end to alert latency in whole milliseconds. |

Flink adds its metric scope prefix and its job and task labels. The latency
histogram uses cumulative `_bucket{le}`, `_count` and `_sum` counters.
PyFlink 1.20 exposes these components as gauge samples through the Flink
reporter. They increase during each task attempt. A negative live sample
appears in the alert diagnostic and is excluded from the histogram.

Set `CG_DETECTOR__METRICS_PORT=9249` for a local mini-cluster with
the Prometheus reporter JAR on the JVM classpath. The reporter can bind
to port 9249 or 9250. With a PyFlink wheel, set `FLINK_HOME` to the
installed `pyflink` directory and point `FLINK_LIB_DIR` at a directory
containing the standard Flink library JARs and the reporter JAR from
`plugins/metrics-prometheus/`.

```bash
CG_DETECTOR__METRICS_PORT=9249 python -m detector.job --mode live
# Run in a second shell
curl -fsS http://127.0.0.1:9249/metrics | grep cg_detector_
curl -fsS http://127.0.0.1:9250/metrics | grep cg_detector_
```

For R1's deployment reporter, set
`metrics.reporter.prom.filterLabelValueCharacters: "false"` to preserve
the `le="+Inf"` label. Compute window-end-to-alert p95 in milliseconds
using the bucket series.

```promql
histogram_quantile(0.95, sum by (le) (
  rate({__name__=~".*_cg_detector_latency_ms_bucket",job_name="cg-detector-live"}[5m])
))
```

The JSON diagnostics `alert_detected`, `trade_rejected` and
`redis_baseline_error` include the replay run ID when known. Rejections
also include the Kafka topic, partition and offset. Run IDs and offsets
are log fields. Compare late-event totals for O7 against `LATE_EVENT`
records written to the live detector DLQ.

### Local load check

A local Kafka, Flink 1.20.5 and Redis run used one Flink subtask,
a five-second watermark and two-second checkpoints. The synthetic
burst contained 569 trades across nine symbols. It produced 16
schema-valid alerts and 18 first window observations across Binance
and ALL. The latest trade used as the latency reference was two seconds
before the window end for each alert.

| Latency | p50 (ms) | p95 (ms) | p99 (ms) |
|---|---:|---:|---:|
| Window end to alert | 8875.26 | 8898.48 | 8898.48 |
| Latest trade event to alert | 10875.26 | 10898.48 | 10898.48 |

Percentiles use nearest rank over the 16 alert payloads. The observed
burst input rate was 370.3 messages/s from producer start until the
input counter reached 569. The peak sampled Flink backpressure was
0 ms/s. Kafka consumer-group lag returned to 0 records after checkpoint.

The cold symbol added two baseline misses. A Redis pause produced two
timeout errors. A late correction produced two feature revisions and
left the window and alert totals at 18 and 16. One expired source
trade added one late count and one live DLQ record at partition 0,
offset 571.

## M11 · Deploy and recover on kind

Use the local kind cluster with the Flink 1.10 operator, Kafka topics from
the registry, Redis and the MinIO bucket `cg-lake` ready. R1 supplies the
`flink` service account and MinIO credentials for the detector's prefixes.
The detector image pins Flink and PyFlink 1.20.5, Java 17, Python 3.11 and
Kafka SQL connector 3.3.0-1.20. Its Hadoop S3 and Prometheus plugins are
installed in the Flink image. Build from the repository root.

```bash
docker build -t cg-detector:dev -f streaming/detector/Dockerfile .
docker run --rm --entrypoint sh cg-detector:dev -c \
  'java -version && python -c "import importlib.metadata as m; print(m.version(\"apache-flink\"))"'
kind load docker-image cg-detector:dev --name cryptoguard

detector_kube() { kubectl --context kind-cryptoguard -n cg-stream "$@"; }
detector_kube get serviceaccount flink
# Provision once with the credential file supplied by R1.
detector_kube create secret generic cg-detector-checkpoints \
  --from-env-file "$DETECTOR_S3_ENV_FILE"
detector_kube apply -f streaming/k8s/detector.flinkdeployment.yaml
detector_kube apply -f streaming/k8s/detector-replay.flinkdeployment.yaml
detector_kube get flinkdeployment
```

The credential file contains `AWS_ACCESS_KEY_ID` and
`AWS_SECRET_ACCESS_KEY`. Keep the file outside the repository. Allow
read, write, delete and list access needed by Flink in
`cg-lake/flink/detector/`. Both jobs use a 30-second checkpoint interval
and Kubernetes HA.

| Mode | Deployment | Kafka group | MinIO prefix under `cg-lake/flink/detector/` |
|---|---|---|---|
| Live | `cg-detector` | `cg-detector-live` | `live/` |
| Replay | `cg-detector-replay` | `cg-detector-replay` | `replay/` |

Each prefix has separate `checkpoints/`, `savepoints/` and `ha/`
paths. The live job starts running. The replay manifest starts suspended
to allow fixture production and run selection first. The outputs still
follow the M09 topic table.

### Run one bounded replay

The proposed [BTC replay experiment](../../ml/docs/R5_COMMANDS.md#replay-btc)
uses R2's converted `quote_qty_usd`. The demo and R2 share the previous
closed minute calculation. The detector consumes the value exactly once.

Produce the canonical fixture or the R2 replay into
`replay.canonical.trades.v1` with a unique `replay_run_id` on every
record. Finish publishing and record the earliest and latest Kafka
offsets per partition from a Kafka client. The source starts at the
retained earliest offsets and captures exclusive end offsets at startup.
Keep the relevant input within Kafka retention for the duration of the
run and record the offset range with the run ID. Limit the fixture to
the local data budget.

```bash
detector_kube create configmap cg-detector-replay-run \
  --from-literal="run-id=$REPLAY_RUN_ID" --dry-run=client -o yaml | detector_kube apply -f -
detector_kube patch flinkdeployment cg-detector-replay --type merge \
  -p '{"spec":{"job":{"state":"running"}}}'
detector_kube get flinkdeployment cg-detector-replay -w
```

`CG_REPLAY_RUN_ID` selects the validated run before dedup and
watermark assignment. Valid trades from other runs increment
`cg_detector_replay_filtered_total`. Keep the same run ID when resuming
from a snapshot. To start an independent run, remove the previous
replay deployment after collecting its output and any snapshots you
need. Reapply the suspended replay manifest, select a new run ID, then
start it. Reuse the existing Kafka topic and leave the live deployment
running during the replay.

For an isolation check on a disposable kind cluster, send the same
canonical event IDs twice to the replay topic with different run IDs.
Select one run per deployment and read new records from the offsets
recorded on all four feature and alert topics. Each replay should produce
only its selected run. With simultaneous live input, live features and
alerts should have null run IDs. The fixture and baseline values from
`tests/test_outputs.py` provide a reference for two pump and two dump
alerts per replay.

### Verify recovery after a TaskManager replacement

Use the live job in the test cluster for this check. Send the pump
portion of a synthetic case before taking the checkpoint. Advance event
time with later trades so the pump window closes. Compare new Kafka
records by querying from the output offsets recorded before the run.

1. Run `detector_kube port-forward svc/cg-detector-rest 8081:8081`
   and open the Flink UI.
   Record the job ID, the completed checkpoint ID and its
   `s3a://cg-lake/flink/detector/live/checkpoints/` location. The
   checkpoint details are available at `/jobs/<job-id>/checkpoints`.
   Record the committed input offsets for `cg-detector-live`.
2. List the target pods with
   `detector_kube get pods -l app=cg-detector,component=taskmanager`.
   Delete the named live TaskManager pod with
   `detector_kube delete pod "$LIVE_TASKMANAGER_POD"` and observe the
   replacement pod, job logs and restored checkpoint.
3. Send the dump and advance event time again once the job is running.
   Compare Kafka records with a control run using the M09 business keys.
   Confirm that the restored dump carries the original pump case ID.
   Record missing and repeated output counts, including any new UUIDs
   for repeated alerts under at-least-once delivery.

For a deliberate redeploy from a retained snapshot, set
`spec.job.initialSavepointPath` to the completed snapshot location and
increment `spec.job.savepointRedeployNonce`. Use the same job mode and
replay selection as the snapshot, then verify the restored offsets and
case state before continuing.

### Local verification

Both manifests passed validation against the Flink Operator 1.10 CRD.
A local Flink PythonDriver run with Kafka, Redis and an S3 emulator
stored checkpoint 2 after the two pump alerts at source offset 25.
A separate JVM restored that checkpoint. The two subsequent dump
alerts matched the original Binance and ALL case IDs.

Kind acceptance requires building the detector image, applying both
deployments with the R1 MinIO credentials and running the TaskManager
replacement check above.

## M12 · Historical replay demo

### DET-01 · Start without R2

From the repository root, use Python 3.11 with the dev requirements installed.
The Python engine needs no broker, Redis, Spark or Flink. It downloads the
selected Binance Vision daily ZIPs and research labels on the first run.
For Linux or WSL:

```bash
export PYTHONPATH="streaming/detector/src:ml/src:${PYTHONPATH:-}"
python -m detector.demo --engine python --event GVT --event GTO
```

In PowerShell:

```powershell
$env:PYTHONPATH = "streaming/detector/src;ml/src;libs/common/src"
python -m detector.demo --engine python --event GVT --event GTO
```

Open `streaming/detector/demo/replay-python.html`. Switch between events,
control and pump days, or Binance and ALL. The chart shows price, volume
and volume z-score. The rule table compares the announcement minute to
the configured thresholds, falling back to the last visible trade window
if there is no trade at that minute. The displayed time identifies the window.

Use `--cache-dir PATH` to change the default `~/.cache/cg-historical`.
After the first run add `--cache-only` to prohibit downloads. A missing
label file, ZIP or checksum stops that run. For a small synthetic test with
no historical files, run `pytest -q streaming/detector/tests/test_detector_flow.py`.

[Event catalog](demo/events.csv) · all dates and times UTC, Binance spot.

| Pair | Baseline | Control | Pump | First announcement | Purpose |
|---|---|---|---|---|---|
| GVT-BTC | 2020-09-15 | 2020-09-16 | 2020-09-17 | 17:59 | Default regression case, includes the 18:00 label |
| GTO-BTC | 2020-11-01 | 2020-11-02 | 2020-11-03 | 16:00 | Second candidate |
| DNT-BTC | 2020-02-25 | 2020-02-26 | 2020-02-27 | 16:00 | Reserve candidate, use instead of GTO |

Selecting GVT and GTO requests six distinct dates and three symbols including
BTC-USDT. All three events exceed the seven-day local budget and are rejected
before I/O. Every label time must match the catalog. Exact duplicate labels
are counted once. Baseline and control days must be free of same-pair labels.
Each run checks ZIP checksums, uses the previous closed BTCUSDT minute for
USD and leaves missing rates null. Symbol mappings apply only inside this demo.

Python reuses the detector's window, baseline, rule and case functions.
It processes ordered, deduplicated trades, using fresh in-memory state per
event. Each hourly baseline uses populated minutes from one prior day. Alerts
identify that source as `snapshot` or the existing `ema` fallback. This mode
cannot measure live latency, watermark handling, Flink recovery or Kafka parity.

### Initial Python results · unchanged pump-v1

| Pair | Replay trades | Features | Alerts including ALL | Binance event delay | Control pumps |
|---|---:|---:|---:|---:|---:|
| GVT-BTC | 11,340 | 1,962 | 4 | 60 s | 0 |
| GTO-BTC | 2,712 | 662 | 0 | Miss | 0 |

| Announcement minute | Volume z ≥ 5 | Price change ≥ 15% | Buy ratio ≥ 75% | Trades ≥ 20 |
|---|---:|---:|---:|---:|
| GVT 17:59 | 233.76 | 27.48% | 81.84% | 526 |
| GTO 16:00 | 261.19 | 5.41% | 73.77% | 119 |

GTO's largest one-minute change across the 27 populated windows in the
−10/+30 minute evaluation range was 5.41%. Lowering the buy ratio alone
would still miss it. Retain pump-v1 as the reference until R4 and R5 agree on
the FX minute, baseline population and independent evaluation days. GVT was
selected to exercise the rule. These two cases are exploratory and cannot
establish O6 or a production threshold. A candidate miss remains visible
in the report. CLI failure covers a regression smoke miss or a Flink
comparison mismatch.

### Kafka and Flink comparison

Use a disposable local Kafka and Redis with the three replay topics
from the registry, the Flink connector JAR, and the dev Python
dependencies. Use a replay-only Redis instance. Set `CG_REDIS__REPLAY_URL`
to its URL if the regular `redis.url` serves live traffic. Without this
override the original disposable Redis setup is used. A conflicting baseline
aborts before publishing that event. Run from the repository root on Linux
or WSL. Populate the cache with the Python command above first, or
supply `--cache-dir` pointing to the six previously downloaded dates.
Set `CG_KAFKA__BOOTSTRAP_SERVERS` when the test broker differs from
the local profile.

```bash
export PYTHONPATH="streaming/detector/src:ml/src:${PYTHONPATH:-}"
export CG_FLINK_JARS=file:///absolute/path/flink-sql-connector-kafka-3.3.0-1.20.jar
python -m detector.demo --engine flink --event GVT --event GTO --cache-only
# For a local page with a button that runs the pipeline
python -m detector.demo --engine flink --event GVT --event GTO --cache-only --serve 8746
```

Open `streaming/detector/demo/replay-local.html` to inspect the latest
actual result and play the two timelines offline. With `--serve`,
open `http://127.0.0.1:8746/` and click **Run detector**. The server
uses the same runner and loads the new report when all jobs finish.
The output HTML and archive cache are local artifacts.

Each run records its run ID, Kafka offset ranges, producer duration and
Flink duration. The first producer is paced at 3600× by default and the
second publishes without pacing. The bounded detector reads the selected
run from Kafka after production completes. The runner reads all new
output from Kafka, checks contract schemas and keys, then compares both
runs to each other and to an in-memory replay of the same trades. Checks
cover every populated minute on both days, including duplicate counts,
case IDs, rule versions, reasons and evidence. Only run IDs, alert UUIDs
and processing timestamps are excluded. For comparison, the offline
`snapshot` source corresponds to the same snapshot seeded into Redis.
An EMA fallback still fails that comparison. The HTML keeps both sets of
alert IDs and Kafka coordinates under the source details. The charts
show the unpaced run. The runner writes the report before failing a
comparison so the mismatched run can be inspected.

R5 evaluation helpers score the Binance alerts to avoid counting the
ALL mirror twice. The report records recall, precision@5, the number
of available ranked alerts, median event-time delay and unmatched pump
alerts per day across the two replay days. The smoke window is ±30
minutes. The R5 scoring window uses 10 minutes before and 30 minutes
after the label.

### DET-01 · Verified local replay on 2026-12-12

Kafka 4.1.2 in KRaft mode, three partitions per replay topic, Redis 7.0.15,
PyFlink 1.20.5 local mini-cluster, Python 3.11 and Java 17 on WSL.
The two speeds apply to publishing before the bounded Flink job starts.
The following are per-run counts with the unchanged pump-v1 rule.

| Pair | Producer | Run ID | Trades | Features | Alerts | Matches Python |
|---|---|---|---:|---:|---:|---|
| GVT-BTC | 3600× | `det01-gvt-btc-2a7bde5c1f31` | 11,340 | 1,962 | 4 | Yes |
| GVT-BTC | Unpaced | `det01-gvt-btc-1944481415af` | 11,340 | 1,962 | 4 | Yes |
| GTO-BTC | 3600× | `det01-gto-btc-243b0eab918c` | 2,712 | 662 | 0 | Yes |
| GTO-BTC | Unpaced | `det01-gto-btc-ea449b113b2e` | 2,712 | 662 | 0 | Yes |

Each GVT run had one pump followed by one dump in each of two cases,
`GVT-BTC:binance:1600365540000000` and `GVT-BTC:ALL:1600365540000000`.
The Binance detection window ended 60 seconds after the label. Both
control days had zero pump alerts. GTO was missed for the same reasons
as in the Python table above. The complete input and output offset ranges
were read back from the isolated broker and checked by run ID.

For a repeatable integration test, point the following variables at
the isolated test services and the populated cache. Keep the connector
JAR and Python paths from the example above. Set both service variables
explicitly in this shell. The test uses a 36,000×
producer and an unpaced producer to reduce wait time. It requires an
exclusive writer because it also checks per-topic offset deltas.

```bash
export CG_DETECTOR_TEST_ARCHIVE="$HOME/.cache/cg-historical"
export CG_DETECTOR_TEST_KAFKA="$CG_KAFKA__BOOTSTRAP_SERVERS"
export CG_DETECTOR_TEST_REDIS_URL="$CG_REDIS__REPLAY_URL"
pytest -q -m integration streaming/detector/tests/test_demo.py
```

For the R5 handoff, replay against a shared test broker with the replay
sink enabled and compare the new IDs with `alerts_replay` per run.
The local run stops at Kafka. It does not establish dashboard delivery,
live latency, R2 ingestion or the final O6 score.

[Research labels](https://github.com/SystemsLab-Sapienza/pump-and-dump-dataset/blob/master/pump_telegram.csv) · [Binance Vision archives](https://github.com/binance/binance-public-data)
