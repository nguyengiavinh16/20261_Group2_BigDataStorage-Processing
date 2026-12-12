# CryptoGuard — Hệ thống Hợp nhất Thu thập, Lưu trữ Lakehouse & Phát hiện Thao túng Thời gian thực

Thư mục `Collect_and_Storage` này đã được **tích hợp hợp nhất** từ 2 phần:
- **Khung kiến trúc, Contract v1, Hạ tầng Kubernetes (R1), Bộ phát hiện thời gian thực PyFlink (R3), ML & Serving (R5)** từ repo chính của nhóm (`20261_Group2_BigDataStorage-Processing`).
- **Toàn bộ mã nguồn thực thi Thu thập, Chuẩn hóa, Lưu trữ Bronze/Silver & Demo Offline (R2 & R4)** được nâng cấp theo đúng chuẩn contract v1 (`_ts_us`, JSON Schema Draft 2020-12, `replay.*` cách ly, catalog Iceberg `cg.*`).

> **Mục tiêu bài toán:** Phát hiện thao túng thị trường tiền mã hóa (`PUMP_SUSPECTED`, `DUMP_PHASE`) trên đa sàn (Binance, OKX, Coinbase, Kraken) và truy vết dòng tiền rủi ro on-chain Ethereum (OFAC, Darklist) về ví sàn tập trung.

---

## 1. Kiến trúc tổng quan (4 luồng dữ liệu)

```mermaid
flowchart LR
    subgraph SRC["1. Nguồn dữ liệu"]
        CEX["4 Sàn WS: Binance, OKX, Coinbase, Kraken<br/>(+ Binance @depth20)"]
        ETH["Ethereum JSON-RPC WS<br/>(ERC-20 Transfer logs + newHeads)"]
        BATCH_SRC["Nguồn Batch<br/>Binance Vision, AWS ETH Parquet,<br/>OFAC XML, MEW Darklist, Sapienza Pump, GDELT"]
    end

    subgraph R2["2. Thu thập & Chuẩn hóa (R2)"]
        COL["Collectors<br/>ingest/src/collectors/*"]
        KRAW["Kafka: raw.*.v1<br/>(RawEnvelope v1)"]
        NORM["Normalizer (PyFlink / local_runner)<br/>Dedup TTL 10p + Gap + DLQ"]
        KCAN["Kafka: canonical.trades.v1<br/>canonical.onchain_transfers.v1"]
        KDLQ["Kafka: dlq.normalizer.v1"]
        ARCH["Bronze Archiver<br/>ingest/src/archiver/"]
        RPL["Replay Tool<br/>ingest/src/replay/binance_vision.py"]
        KREP["Kafka: replay.canonical.trades.v1"]
    end

    subgraph R3["3. Phát hiện Thời gian thực (R3)"]
        DET["PyFlink Detector<br/>streaming/detector/src/detector/<br/>(Windows 1m -> Features -> Rules -> Cases)"]
        KALERT["Kafka: alerts.v1 / replay.alerts.v1<br/>features.symbol_1m.v1"]
    end

    subgraph R4["4. Batch Lakehouse & Graph (R4)"]
        AIR["Airflow DAGs<br/>batch/airflow/dags/"]
        BING["Batch Ingest<br/>batch/src/cg_batch/ingest/"]
        BRONZE[("MinIO / GCS: s3://cg-lake/bronze/<br/>(Bất biến, .jsonl.gz / .zip / .parquet)")]
        SPK["PySpark -> Apache Iceberg<br/>cg.silver.* & cg.gold.*"]
        GRAPH["Taint Propagation & Graph<br/>cg_batch/graph/taint.py"]
    end

    subgraph R5["5. Phục vụ & Đánh giá (R5)"]
        RED[("Redis<br/>baseline:*, wallet_risk:*, exchange_wallet:*")]
        MON[("MongoDB & FastAPI<br/>alerts, cases, wallet_risk")]
        ML["ML & Evaluation<br/>ml/src/cg_ml/"]
    end

    CEX --> COL
    ETH --> COL
    COL --> KRAW
    KRAW --> NORM
    NORM --> KCAN
    NORM --> KDLQ
    KRAW --> ARCH --> BRONZE
    KCAN --> ARCH
    KALERT --> ARCH
    KDLQ --> ARCH

    KCAN --> DET
    KREP --> DET
    BATCH_SRC --> RPL --> KREP
    RED -.->|"Baseline & Wallet Risk"| DET
    DET --> KALERT --> MON
    KALERT --> ML

    BATCH_SRC --> AIR --> BING --> BRONZE --> SPK --> GRAPH
    GRAPH --> RED
    GRAPH --> MON
```

4 luồng vận hành tách biệt:
1. **Hot Path (vài giây):** `Collectors` → `raw.*.v1` → `Normalizer` → `canonical.*.v1` → `Detector (R3)` → `alerts.v1` → `MongoDB / API`.
2. **Cold Path (giờ/ngày):** `Airflow` → `Batch Ingest` → `s3://cg-lake/bronze/` → `Spark MERGE` → `cg.silver.*` & `cg.gold.*` (Iceberg JDBC Catalog trên Postgres).
3. **Feedback Path (hằng ngày):** `Gold` xuất `baseline:<symbol>:<exchange>:<hour>`, `wallet_risk:<address>`, `exchange_wallet:<address>` lên `Redis` để làm giàu cho `Detector (R3)`.
4. **Replay Path (cô lập hoàn toàn):** `replay.binance_vision` đọc `.zip` từ Bronze, xuất `CanonicalTrade v1` có gắn `replay_run_id` vào riêng `replay.canonical.trades.v1` — **tuyệt đối không trộn vào topic live**.

---

## 2. Hợp đồng dữ liệu (Data Contracts v1) & 5 "Bẫy dữ liệu bẩn"

Mọi giao tiếp giữa R1–R5 đều đi qua **`contracts/`** và được kiểm định tự động bằng JSON Schema Draft 2020-12 (`additionalProperties: false`) thông qua `cryptoguard_common.contracts.validate`:

1. **Đơn vị thời gian thống nhất Micro-giây UTC (`_ts_us`, ADR-0004):**
   - Khắc phục bẫy Binance Vision chuyển từ mili-giây (13 chữ số) sang micro-giây (16 chữ số) từ năm 2025, OKX gửi chuỗi ms, Coinbase/Kraken gửi ISO-8601.
   - `epoch_to_us()` và `iso_to_us()` chuẩn hóa toàn bộ về số nguyên micro-giây UTC (`event_ts_us`, `ingest_ts_us`, `block_ts_us`).
2. **Chiều giao dịch bị viết ngược (`taker_side`):**
   - Binance `m=True` (buyer is maker) → `taker_side="sell"`; `m=False` → `"buy"`.
   - Coinbase `side` là chiều của **Maker** → tự động đảo ngược (`"buy"` → `"sell"`, `"sell"` → `"buy"`).
   - OKX & Kraken v2 `side` là chiều của Taker → giữ nguyên.
3. **Chuẩn hóa mã cặp & chính sách từ chối symbol lạ:**
   - Tra cứu qua `contracts/reference/symbol_map.csv` (`XBT/USD` → `BTC-USD`, `PEPEUSDT` → `PEPE-USDT`).
   - Symbol chưa khai báo **không tự đoán** mà bị đẩy sang `dlq.normalizer.v1` với mã `UNKNOWN_SYMBOL`.
4. **On-chain Ethereum (`onchain_transfer.v1`, `amount_raw`, `Chain Reorg`):**
   - Giải mã `topics[1..2]` (địa chỉ chữ thường) và `data` hex lưu dưới dạng chuỗi thập phân chính xác tuyệt đối `amount_raw` (tránh tràn `2^64`).
   - Đối chiếu `contracts/reference/token_registry.csv` chống token giả mạo tên `USDT`; token ngoài danh bạ gán `amount = null` và đếm vào Data Quality (không đoán `10^18`).
   - Theo dõi `newHeads` để phân loại `pending` / `confirmed`, và giữ nguyên log có `removed: true` khi chain reorg để phát bản ghi `status = "retracted"` (dùng khóa dedup `:retract` riêng).
   - Quy đổi USD lịch sử bằng **as-of join** theo `cg.silver.minute_price` (tuyệt đối không dùng giá tương lai).
5. **Khử trùng, Dò hở, DLQ & Tin tức GDELT:**
   - `TtlDedupSet` (10 phút theo `event_id`), `GapTracker` / `TradeGapTracker` theo dõi `trade_id` bị nhảy cóc.
   - Bản ghi lỗi không làm sập luồng mà bọc nguyên bản kèm tọa độ Kafka (`source_topic`, `source_partition`, `source_offset`, `error_type`) sang `dlq.normalizer.v1` / `dlq.detector.v1`.
   - `filter_gdelt_gkg_rows` lọc các ticker trùng từ tiếng Anh (`MEME`, `ONE`, `LINK`, `SUI`, `PEOPLE`...) yêu cầu phải có ngữ cảnh crypto.

---

## 3. Cấu trúc thư mục & Vai trò

| Thư mục / File | Vai trò | Nội dung chính |
|---|---|---|
| [`contracts/`](contracts/) | Chung | 8 JSON Schema (`*.v1.schema.json`), `kafka-topics.yaml` (15 topics), samples valid/invalid, bảng tham chiếu (`symbol_map.csv`, `token_registry.csv`, `exchange_wallets.csv`) |
| [`libs/common/`](libs/common/) | Chung | Gói `cryptoguard_common`: `config.py`, `contracts.py`, `timeutil.py`, `reference.py`, `binance_vision.py`, `features.py` (dùng chung cho Flink & Spark) |
| [`config/`](config/) | Chung | `base.yaml`, `local.yaml`, `cloud.yaml` (override qua `CG_PROFILE` và biến môi trường `CG_*`) |
| [`ingest/src/`](ingest/src/) | **R2** | `collectors/` (Binance, Binance Depth, OKX, Coinbase, Kraken, ETH RPC), `archiver/bronze_archiver.py` (ghi `.jsonl.gz` at-least-once), `replay/binance_vision.py` (merge `heapq` phát vào `replay.canonical.trades.v1`) |
| [`streaming/normalizer/`](streaming/normalizer/) | **R2** | `adapters.py`, `onchain.py`, `dedup.py`, `gaps.py`, `normalize.py` (`NormalizerPipeline`), `local_runner.py` (Python thuần), `job.py` (PyFlink DataStream) |
| [`streaming/detector/`](streaming/detector/) | **R3** | Bộ phát hiện thời gian thực hoàn chỉnh: `validation.py`, `windows.py`, `baseline.py`, `rules.py`, `cases.py`, `onchain.py`, `job.py` (PyFlink), báo cáo `DET-02..08` |
| [`batch/`](batch/) | **R4** | `ddl/iceberg_tables.sql` (catalog `cg`), `cg_batch/bronze_store.py`, `ingest/` (`binance_vision`, `aws_eth`, `ofac`, `darklist`, `pump_dataset`, `gdelt`), `jobs/` (`apply_ddl`, `bronze_to_silver_trades`, `silver_minute_price`, `silver_onchain_transfers`, `silver_labels`, `wallet_graph`), `graph/taint.py`, `airflow/dags/` (4 DAGs) |
| [`ml/`](ml/) & [`serving/`](serving/) | **R5** | Metric đánh giá `cg_ml/evaluation/metrics.py`, MongoDB schema, khung FastAPI `cg_serving/api.py` |
| [`infra/`](infra/) | **R1** | Manifest Kubernetes (`kind` local & GCP), `scripts/gen_topics.py`, `scripts/create_topics_local.py`, Postgres init SQL |
| [`demo_offline.py`](demo_offline.py) | Demo | Chạy thử trọn 5 chặng Collect → Normalize → Bronze `.jsonl.gz` → Batch/Silver/Graph → Detector `Alert v1` hoàn toàn offline |
| [`docker-compose.yml`](docker-compose.yml) | Dev nhanh | Bật nhanh Kafka (`:32100`), Kafka UI (`:8080`), MinIO (`:30900`), Postgres (`:30432`), Redis (`:30379`), MongoDB (`:30017`) |

---

## 4. Hướng dẫn chạy & kiểm thử

### Cách 1: Chạy Offline trên máy cá nhân (Không cần Docker / K8s — 5 giây)

Từ thư mục `Collect_and_Storage`:

```powershell
# 1. Cài đặt gói dùng chung (chỉ cần chạy 1 lần trong .venv)
..\.venv\Scripts\python.exe -m pip install -e .\libs\common

# 2. Chạy demo trọn vẹn 5 tầng (R2 -> Bronze -> R4 -> R3 Alert v1)
..\.venv\Scripts\python.exe demo_offline.py

# Hoặc giữ lại thư mục Bronze mẫu (.jsonl.gz, .zip, .xml, .json) để kiểm tra:
..\.venv\Scripts\python.exe demo_offline.py --keep-dir ./demo_bronze

# 3. Chạy toàn bộ unit test & contract test (250+ test cases):
..\.venv\Scripts\pytest.exe -q

# 4. Kiểm tra lint mã nguồn:
..\.venv\Scripts\ruff.exe check .

# 5. (Tùy chọn, cần Internet) Thu thử dữ liệu thật từ Binance ra màn hình trong 10 giây:
$env:PYTHONPATH = "ingest\src"
..\.venv\Scripts\python.exe -m collectors.main --source binance --stdout --symbols BTCUSDT,PEPEUSDT --duration-seconds 10
```

### Cách 2: Chạy nhanh bằng Docker Compose (Kafka + MinIO + Postgres + Redis + Apps)

Các cổng được cấu hình khớp với `config/base.yaml`:

```powershell
Copy-Item .env.example .env

# Bật hạ tầng lõi (Kafka :32100, Kafka UI :8080, MinIO :30900/:30901, Postgres :30432, Redis :30379, Mongo :30017)
docker compose up -d

# Bật thêm các ứng dụng thu thập, chuẩn hóa và lưu kho Bronze
docker compose --profile apps up -d --build
docker compose logs -f collector-binance normalizer archiver
```

- **Kafka UI:** `http://localhost:8080`
- **MinIO Console:** `http://localhost:30901` (tài khoản mặc định trong `.env.example`, bucket `cg-lake`)

Tắt Docker Compose:
```powershell
docker compose --profile apps down
```

### Cách 3: Chạy trên Kubernetes (`kind` local → GCP `kubeadm`, chuẩn ADR-0001)

Trên Linux hoặc WSL2 Ubuntu:

```bash
cp .env.example .env
make dev-install
make test
make up             # kind + Strimzi Kafka + MinIO + Postgres
make up-stream      # + Flink Kubernetes Operator (R2, R3)
make up-batch       # + Spark Operator + Airflow (R4, R5)
make up-serving     # + MongoDB + Redis (R3, R5)
make status
```

---

## 5. Tài liệu tham khảo nội bộ
- [docs/architecture.md](docs/architecture.md) — Kiến trúc 4 luồng và nguyên tắc thiết kế
- [docs/data-contracts.md](docs/data-contracts.md) — Quy ước contract, reason codes, Redis keys, Mongo collections
- [docs/decisions/](docs/decisions/) — Các quyết định kiến trúc (ADR-0001 đến ADR-0005)
- [team/](team/) — Phân công phạm vi & tiêu chí chấp nhận từng vai trò R1–R5
