# DAGs (owner R4)

| DAG | Schedule | Task IDs | Produces |
|---|---|---|---|
| `binance_vision_daily` | daily (paused) | BAT-03 ✅ Bronze, BAT-04 ✅ `silver_trades`, BAT-05 `gold_features` | bronze/binance_vision → silver.minute_price, silver.trades → gold.symbol_features_1m, gold.symbol_baseline, Redis `baseline:*` |
| `labels_refresh` | daily (paused) | BAT-06 | bronze/ofac, bronze/darklist, bronze/pump_dataset → silver.labels, gold.pump_cases |
| `aws_eth_transfers_daily` | manual (1 ETH day budget) | BAT-07 `silver_onchain`, BAT-08/09 `wallet_graph` | ETHUSDT klines + bronze/aws_eth → silver.onchain_transfers → gold.wallet_edges, gold.wallet_risk, Redis `wallet_risk:*` / `exchange_wallet:*`, Mongo `wallet_risk` |
| `data_quality_daily` | daily + Dataset `cg://silver/trades` (paused) | BAT-14, BAT-17 | gold.data_quality_daily (O7) |
| `lakehouse_maintenance` | daily 03:00 UTC (paused) | BAT-17 | compacted files, expired snapshots, no orphan files in every table |

Every heavy step is a SparkApplication (`cg_batch.spark_k8s.submit_and_wait`); the DAG files only plan and wait.
E2E check without unpausing: `airflow dags test <dag_id> <date>` inside the scheduler pod, with `-c '{...}'` params.

Bronze layout (object storage, bucket `cg-lake`):

```
bronze/binance_vision/spot/trades/<SYMBOL>/<YYYY-MM-DD>.zip
bronze/binance_vision/spot/klines_1m/<QUOTE>USDT/<YYYY-MM-DD>.zip   (USD price of non-USD quotes)
bronze/aws_eth/token_transfers/date=<YYYY-MM-DD>/*.parquet      (tracked tokens only)
bronze/ofac/sdn/<YYYY-MM-DD>.xml
bronze/darklist/<YYYY-MM-DD>.json
bronze/pump_dataset/<git-sha>/...
bronze/kafka/<topic>/dt=<YYYY-MM-DD>/hour=<HH>/*.jsonl.gz        (written by ingest/archiver, R2)
```
