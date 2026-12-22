# ingest/: collectors, replay, archiver (owner: R2)

| Module | Task | Status | Output |
|---|---|---|---|
| `src/collectors/base.py` | ING-02 | implemented + unit-tested (`SubscriptionError`, per-stream `seq`, backoff on clean close/sub error) | RawEnvelope v1 -> `raw.trades.<source>.v1` |
| `src/collectors/binance.py` | ING-03 | implemented + real-sample tested | same |
| `src/collectors/okx.py` | ING-04 | implemented + real-sample tested (`pong`, `count`-aware gaps, `trades` / `trades-all`) | same |
| `src/collectors/coinbase.py`, `kraken.py` | ING-12 (P4) | implemented + unit-tested (`BTC-USD` / `BTC/USD` + USD watchlist fallback) | same |
| `src/collectors/eth_rpc.py` | ING-10 (P3) | implemented + real-sample tested (`logs` + `newHeads` keyed `"new_head"`) | `raw.eth.transfers.v1` |
| `src/replay/binance_vision.py` | ING-07 | implemented (disk-streamed zip, `heapq.merge`, pacing, bad-row isolation, manifest w/ `from`/`to`, `on_delivery`) | `replay.canonical.trades.v1` |
| `src/archiver/bronze_archiver.py` | ING-08 | implemented (hourly `.jsonl.gz`, earliest default, commit-after-write, ADR-0009, metrics `:9108`) | Bronze `bronze/kafka/<topic>/dt=.../` |

## Run on the host (fast dev loop)

For the proposed [BTC replay experiment](../ml/docs/R5_COMMANDS.md#replay-btc),
`--btc-usd` requires full UTC days, mapped BTC pairs, R4 Bronze klines for
each date and the preceding day, and `--manifest-out`. The default is unchanged.

```bash
make up                                   # Kafka reachable at localhost:32100
source .venv/bin/activate && pip install -r ingest/requirements.txt

# Live collectors (--stdout skips Kafka/HTTP server for quick checks)
PYTHONPATH=libs/common/src:ingest/src python -m collectors.main --source binance
PYTHONPATH=libs/common/src:ingest/src python -m collectors.main --source okx
PYTHONPATH=libs/common/src:ingest/src python -m collectors.main --source eth_rpc

# Bronze archiver
PYTHONPATH=libs/common/src:ingest/src python -m archiver.bronze_archiver --metrics-port 9108

# Replay binance.vision daily zips strictly to replay.canonical.trades.v1
PYTHONPATH=libs/common/src:ingest/src python -m replay.binance_vision \
  --symbol BTCUSDT --date 2026-11-16 --speed 50 --run-id auto
```

## Run in the cluster

```bash
make image-ingest
kubectl apply -f ingest/k8s/collector.yaml
kubectl apply -f ingest/k8s/collector-eth.yaml
kubectl apply -f ingest/k8s/archiver.yaml
# Optional P4 collectors:
# kubectl apply -f ingest/k8s/collector-p4.yaml
kubectl -n cg-ingest logs deploy/collector-binance -f
```

## Metrics (port 9108)

`cg_collector_messages_total{source}`, `cg_collector_control_messages_total{source}`, `cg_collector_reconnects_total{source,reason}`, `cg_collector_gaps_total{source}`, `cg_collector_delivery_errors_total{source}`, `cg_collector_connected{source}`, `cg_collector_last_message_ts_seconds{source}`, `cg_archiver_objects_written_total{topic}`, `cg_archiver_records_written_total{topic}`, `cg_archiver_flush_errors_total{topic}`.
