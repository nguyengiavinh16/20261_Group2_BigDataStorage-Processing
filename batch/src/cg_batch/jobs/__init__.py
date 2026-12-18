"""Spark jobs. Each module has `main()` and is launched by a SparkApplication (batch/k8s) triggered from Airflow.

| Module | Task | Reads | Writes |
|---|---|---|---|
| bronze_to_silver_trades | BAT-04 | bronze/binance_vision/{klines_1m,trades}, bronze/kafka/canonical.trades.v1 | silver.minute_price, silver.trades |
| gold_symbol_features | BAT-05 | silver.trades | gold.symbol_features_1m, gold.symbol_baseline (+ Redis export) |
| labels | BAT-06 | bronze/ofac, bronze/darklist, bronze/pump_dataset, (bronze/elliptic) | silver.labels, gold.pump_cases |
| onchain_transfers | BAT-07 | s3://aws-public-blockchain (anonymous) → bronze/aws_eth/token_transfers, bronze klines_1m | silver.onchain_transfers (+ silver.minute_price ETH) |
| wallet_graph | BAT-08/09 | silver.onchain_transfers, silver.labels | gold.wallet_edges, gold.wallet_risk (+ Redis/Mongo export) |
| stream_trades | BAT-15 | Kafka canonical.trades.v1, silver.minute_price, gold.symbol_baseline | silver.trades, silver.trades_quarantine, gold.symbol_features_1m, gold.stream_quality_1m |
| stream_onchain (query of stream_trades) | BAT-15 | Kafka canonical.onchain_transfers.v1, silver.minute_price, gold.symbol_features_1m | silver.onchain_transfers, silver.trades_quarantine |
| stream_orderbook (query of stream_trades) | BAT-15 | Kafka raw.depth.binance.v1 | silver.orderbook_snapshots, silver.trades_quarantine |
| maintenance | BAT-17 | every table | same rows in fewer files; old snapshots and orphan files removed |
| data_quality | BAT-14 | bronze trades/klines/aws_eth, bronze/kafka/canonical.trades.v1 + dlq.* | gold.data_quality_daily |
"""
