# Batch Data Sources & Known Traps (BAT-01)

Reference notes for batch ingestion modules in `batch/src/cg_batch/ingest/` and Spark Silver/Gold jobs in `batch/src/cg_batch/jobs/`.

## 1. Sources Overview

| Source | Module | Location / Endpoint | Bronze Key Pattern | Target Iceberg Table(s) |
|---|---|---|---|---|
| **Binance Vision** | `cg_batch.ingest.binance_vision` | `https://data.binance.vision/data/spot/daily/{trades,klines}/...` | `bronze/binance_vision/spot/{trades,klines_1m}/<SYMBOL>/<YYYY-MM-DD>.zip` | `cg.silver.trades`, `cg.silver.minute_price` |
| **AWS Public Blockchain ETH** | `cg_batch.ingest.aws_eth` | `s3://aws-public-blockchain/v1.0/eth/token_transfers/date=<YYYY-MM-DD>/` (`--no-sign-request`, `us-east-2`) | `bronze/aws_eth/token_transfers/dt=<YYYY-MM-DD>/<part>.parquet` | `cg.silver.onchain_transfers` |
| **OFAC SDN XML** | `cg_batch.ingest.ofac` | `https://sanctionslistservice.ofac.treas.gov/api/PublicationPreview/exports/SDN_ADVANCED.XML` | `bronze/ofac/dt=<YYYY-MM-DD>/sdn_advanced.xml` | `cg.silver.labels` |
| **MEW Darklist** | `cg_batch.ingest.darklist` | `MyEtherWallet/ethereum-lists` (`addresses-darklist.json`) | `bronze/darklist/dt=<YYYY-MM-DD>/addresses-darklist.json` | `cg.silver.labels` |
| **Sapienza Pump Dataset** | `cg_batch.ingest.pump_dataset` | `SystemsLab-Sapienza/pump-and-dump-dataset` (`pump_telegram.csv`) | `bronze/pump_dataset/pump_telegram.csv` | `cg.silver.labels`, `cg.gold.pump_cases` |
| **GDELT 2.0 GKG** | `cg_batch.ingest.gdelt` | `http://data.gdeltproject.org/gdeltv2/lastupdate.txt` | `bronze/gdelt/dt=<YYYY-MM-DD>/<filename>` | News signal / Bronze archive |
| **Kafka Bronze Archive** | `archiver.bronze_archiver` | Kafka topics `raw.*`, `canonical.*`, `features.*`, `alerts.*`, `dlq.*` | `bronze/kafka/<topic>/dt=<YYYY-MM-DD>/hour=<HH>/<part>-<offset>.jsonl.gz` | `cg.silver.trades`, `cg.gold.alerts_history`, `cg.gold.data_quality_daily` |

## 2. Known Data Traps Handled in Code

1. **Binance Vision timestamp shift (ms → µs):** Headerless daily CSVs use 13-digit milliseconds historically and 16-digit microseconds from 2025 onward. `cryptoguard_common.timeutil.epoch_to_us` normalizes both cleanly; `.CHECKSUM` SHA-256 is verified on download (`verify_sha256`).
2. **AWS ETH Parquet schema & raw `uint256` amounts:** `value` is raw integer units before decimals and may exceed 64-bit integers. `silver_onchain_transfers.py` keeps `amount_raw` as string, filters/joins against `token_registry.csv` (preventing spoofed token symbols), divides by `10^decimals`, and performs an **as-of join** (`block_ts_us >= minute_ts_us`, latest minute price ≤ block time) against `cg.silver.minute_price`.
3. **OFAC SDN XML namespaces:** `cg_batch.ingest.ofac` uses `defusedxml` with namespace-agnostic tag matching (`_local_name`) and parses `Digital Currency Address - <CHAIN>` features, normalizing EVM addresses to lowercase.
4. **GDELT ambiguous tickers:** Tickers such as `ONE`, `MEME`, `PEOPLE`, `LINK`, `SUI`, `SUN`, `NEAR`, `GAS`, `WIN` match common English words; `filter_gdelt_gkg_rows` requires crypto context keywords alongside the ticker.
5. **Local Data Budget (`config/local.yaml`):** Batch DAGs (`binance_vision_daily`, `aws_eth_transfers_daily`) clamp symbols/days to `data_budget.max_symbols` and `data_budget.max_days_history` so local `kind` / laptop runs stay fast and bounded.
