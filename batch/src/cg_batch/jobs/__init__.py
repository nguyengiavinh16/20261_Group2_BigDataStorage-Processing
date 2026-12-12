"""Spark jobs. Each module has `main()` and is launched by a SparkApplication (batch/k8s) triggered from Airflow.

| Module | Task | Reads | Writes |
|---|---|---|---|
| apply_ddl | BAT-02 | batch/ddl/iceberg_tables.sql | cg.silver.* & cg.gold.* schemas |
| bronze_to_silver_trades | BAT-04 | bronze/binance_vision/trades, bronze/kafka/canonical.trades.v1 | cg.silver.trades |
| silver_minute_price | BAT-05 | bronze/binance_vision/klines_1m | cg.silver.minute_price |
| gold_symbol_features | BAT-05 | cg.silver.trades | cg.gold.symbol_features_1m, cg.gold.symbol_baseline (+ Redis export) |
| silver_labels | BAT-06 | bronze/ofac, bronze/darklist, bronze/pump_dataset | cg.silver.labels |
| gold_pump_cases | BAT-06 | cg.silver.labels, cg.silver.trades | cg.gold.pump_cases |
| silver_onchain_transfers | BAT-07 | bronze/aws_eth/token_transfers, cg.silver.minute_price | cg.silver.onchain_transfers |
| wallet_graph | BAT-08/09 | cg.silver.onchain_transfers, cg.silver.labels | cg.gold.wallet_edges, cg.gold.wallet_risk (+ Redis/Mongo export) |
| gold_alerts_history | BAT-14 | bronze/kafka/alerts.v1, bronze/kafka/replay.alerts.v1 | cg.gold.alerts_history |
| data_quality | BAT-14 | bronze/kafka/dlq.*, cg.silver.* | cg.gold.data_quality_daily |
"""
