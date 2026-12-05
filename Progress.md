# Báo cáo Tiến độ Dự án CryptoGuard (`Progress.md`)

> **Cập nhật lần đầu:** 2026-12-05 (dựa trên kiểm tra toàn bộ mã nguồn hiện có so với tài liệu *CryptoGuard Project Brief*)  
> **Mục tiêu:** Đánh giá chính xác những gì đã hoàn thành, những lỗi/bất đồng bộ kỹ thuật đang tồn tại, và danh sách chi tiết các hạng mục còn thiếu để tiếp tục hoàn thiện dự án.

---

## 1. Tổng quan bài toán CryptoGuard (theo Project Brief)

**CryptoGuard** là hệ thống Big Data giám sát thao túng thị trường crypto và rửa tiền on-chain theo kiến trúc **Lambda / Lakehouse + Real-time Feedback Loop**:

1. **4 hành vi gian lận cần phát hiện:**
   - **Pump-and-dump** (MVP): đẩy giá & volume đột biến qua lệnh mua taker chủ động trên coin vốn hóa nhỏ/vừa rồi xả hàng.
   - **Wash trading** (Nâng cao): tự mua tự bán tạo volume ảo (volume cao nhưng giá không đổi, khối lượng lặp lại, nhịp lệnh đều, lệch volume giữa các sàn).
   - **Spoofing / Layering** (Nâng cao): đặt tường lệnh lớn trên order book rồi hủy nhanh trước khi khớp.
   - **Rửa tiền on-chain (AML/KYT)** (MVP + Nâng cao): tiền từ ví trừng phạt/scam (OFAC, darklist) đi qua nhiều lớp trung gian/mixer, sau đó nạp vào ví sàn.
2. **Ý tưởng sáng tạo cốt lõi:** Nối dữ liệu **On-chain (Ethereum)** với **Off-chain (CEX)** — phát hiện dòng tiền từ ví rủi ro chảy vào ví nạp sàn ngay trước đợt pump/thao túng.
3. **5 nhóm nguồn dữ liệu (10 nguồn):**
   - **Nhóm A (Real-time):** A1 Binance WS, A2 Coinbase/Kraken/OKX WS, A3 Ethereum Public RPC WS.
   - **Nhóm B (Lịch sử CEX):** B1 `data.binance.vision` (trades, klines 1m).
   - **Nhóm C (Lịch sử On-chain):** C1 AWS Public Blockchain Data (`eth/token_transfers` Parquet).
   - **Nhóm D (Nhãn Ground Truth):** D1 OFAC SDN XML, D2 MEW Darklist JSON, D3 OpenSanctions, D4 Sapienza Pump-and-dump dataset, D5 Elliptic dataset.
   - **Nhóm E (Ngữ cảnh & Tham chiếu):** E1 GDELT 2.0 (tin tức mỗi 15 phút), E2 Bảng tham chiếu (`symbol_map`, `token_registry`, `exchange_wallets`, `minute_price`).
4. **8 Đầu ra kỳ vọng (Expected Outputs O1–O8):**
   - **O1 (MVP):** Feed cảnh báo real-time (REST + WebSocket + Dashboard).
   - **O2 (MVP):** Case điều tra (gom pump/dump thành hồ sơ, biểu đồ giá/volume, bảng feature).
   - **O3 (MVP):** Điểm rủi ro ví (`GET /wallets/{address}/risk`, đường đi tới ví bẩn, benchmark Elliptic).
   - **O4 (Nâng cao):** Graph điều tra trực quan (mạng ví quanh case/ví, subgraph nhiều bước).
   - **O5 (MVP):** Dashboard thị trường (top coin bất thường, heatmap `volume_z`, so sánh volume giữa các sàn).
   - **O6 (MVP):** Báo cáo đánh giá mô hình (Recall, Precision@k, Detection Delay, False Alerts/day, so sánh Rule vs ML).
   - **O7 (MVP):** Data Quality Report (theo nguồn/ngày: records, % trùng, % lỗi schema, gap, độ trễ, DLQ).
   - **O8 (MVP):** Dashboard hệ thống (Grafana: throughput, consumer lag, latency p50/p95/p99, tài nguyên pod, chaos failover).
5. **Phân công 5 thành viên:** Người 1 (Infra/K8s), Người 2 (Ingest & Normalizer), Người 3 (Real-time Detector), Người 4 (Batch/Lakehouse/Graph), Người 5 (ML/Serving/Evaluation).

---

## 2. Đánh giá tiến độ chi tiết tại thời điểm kiểm tra ban đầu

| Phân hệ | Trạng thái | Tỉ lệ ước tính | Đã làm được |
|---|---|---:|---|
| **Hạ tầng & K8s (`infra/`, `docker-compose.yml`)** | Khá đầy đủ (còn lỗi cấu hình) | ~80% | `docker-compose.yml` đủ profile; Dockerfiles (`python-app`, `flink`, `spark`, `airflow`, `mlflow`); K8s manifests (`k3s`, Longhorn, MetalLB, Strimzi KRaft, topics, MinIO, Postgres, Mongo, Redis, Flink/Spark Operator, Airflow, Prometheus/Grafana/Loki, chaos scripts); Grafana O7 & O8 JSON. |
| **Contracts & Common (`common/`, `config/`, `docs/`)** | Đầy đủ | ~85% | `config.py`, `topics.py` (13 topic), `schemas.py` (`RawEnvelope`, `CanonicalTrade` v2, `Alert` v1, DLQ), `symbols.py`, `timeutils.py`, `metrics.py`, `kafka_io.py`, `pairs.yaml` (20 cặp / 4 sàn), `data_contracts.md`, `CODE_STYLE.md`, `scripts/create_topics.py`. |
| **Thu thập & Replay (`ingest/`)** | Gần xong | ~80% | Collectors cho Binance (`@trade`), Coinbase, Kraken v2, OKX v5, ETH logs; `bronze_sink.py` & `s3_sink.json`; `download_binance_vision.py`, `replay_binance_vision.py` (`--speed`), `synthetic_pump.py`. |
| **Streaming (`streaming/`)** | Chạy được bản local, Flink còn lỗi | ~70% | Normalizer: adapter đủ 4 sàn + ETH, `TtlDedupSet`, `TradeGapTracker`, `local_runner.py`, `flink_job.py` bản đầu. Detector: cửa sổ 1m/5m, baseline Redis+Welford/EWMA, `PumpRule`, `DumpRule`, `WashTradingRule`, `CrossVenueRule`, `CaseManager`, `ModelScorer`, `local_runner.py`, `flink_job.py`. |
| **Batch, Lakehouse & Graph (`batch/`)** | Mới xong Bronze & Silver | ~45% | `s3.py`, `spark_session.py`, 6 Bronze ingester (`binance_vision`, `aws_eth`, `ofac`, `darklist`, `pump_dataset`, `gdelt`), `ref_tables.py`, 5 job Silver (`silver_trades`, `silver_minute_price`, `silver_token_transfers`, `silver_labels`, `silver_pump_events`), `batch/graph/taint.py` (Python thuần). |
| **ML & Đánh giá (`ml/`)** | Xong Train, thiếu Eval | ~55% | `synthetic.py`, `datasets.py`, `train_isolation_forest.py`, `train_xgboost.py`, `registry.py` (MLflow + Redis), `explain.py` (SHAP/gain fallback). |
| **Serving API & Dashboard (`serving/`)** | Xong MVP cơ bản | ~65% | FastAPI + WebSocket (`/health`, `/alerts`, `/cases`, `/wallets/{addr}/risk`, `/symbols/{sym}/features`, `/dq/reports`, `/ws/alerts`), Mongo sinks (`alerts_to_mongo.py`, `features_to_mongo.py`), Dashboard 3 tab (O1, O2 một phần, O3, O7). |
| **Kiểm thử & Tài liệu (`*/tests/`, `README.md`)** | Chưa làm | ~5% | Có `docs/data_contracts.md` và `docs/CODE_STYLE.md`, nhưng **chưa có bất kỳ file test nào** và `README.md` mới chỉ có 1 dòng `# Test_Antigravity`. |

---

## 3. Dự án CÒN THIẾU những gì? (Chi tiết theo mức ưu tiên)

### A. Các hạng mục BẮT BUỘC (MVP & Luồng cốt lõi)

1. **Toàn bộ tầng Gold của Batch Spark (6 job còn thiếu trong `batch/spark/jobs/`):**
   - `gold_symbol_features.py`: tổng hợp `lake.silver.trades` thành `lake.gold.symbol_minute_features` và đẩy `baseline:{exchange}:{symbol}:{hour_of_week}` sang Redis cho Detector dùng real-time.
   - `gold_wallet_edges.py`: tổng hợp `lake.silver.token_transfers_usd` thành `lake.gold.wallet_edges` (`src`, `dst`, `total_usd`, `tx_count`, `first_ts`, `last_ts`).
   - `gold_wallet_risk.py`: chạy thuật toán taint + PageRank (kết hợp GraphFrames/taint engine) trên `wallet_edges` + `silver.labels` + `exchange_wallets`, ghi `lake.gold.wallet_risk` và đồng bộ `wallet_risk:{address}` sang Redis.
   - `gold_pump_cases.py`: khớp `cases` từ MongoDB với `lake.silver.pump_events` (D4) để ghi `lake.gold.pump_cases`.
   - `dq_daily.py`: tổng hợp chỉ số chất lượng dữ liệu hằng ngày ghi `lake.gold.dq_daily` và đẩy vào MongoDB `dq_reports` (để Dashboard O7 hiển thị).
   - `elliptic_validate.py`: kiểm chứng thuật toán graph trên Elliptic dataset (hoặc đồ thị benchmark tương đương), tính ROC-AUC / PR-AUC / Precision@k so với baseline 1-hop.

2. **Toàn bộ Airflow DAGs (`batch/airflow/dags/`):**
   - Thư mục `batch/airflow/dags` hoàn toàn chưa tồn tại dù `docker-compose.yml` và `airflow-values.yaml` đang trỏ `DAGS_FOLDER` vào `/opt/cryptoguard/batch/airflow/dags`.
   - Thiếu các DAG: nạp Bronze hằng ngày, chạy Lakehouse ETL Silver→Gold hằng ngày, và nạp GDELT mỗi 15 phút.

3. **Khung đánh giá mô hình & Output O6 (`ml/evaluation/`):**
   - Thư mục `ml/evaluation/` hoàn toàn chưa có (dù được nhắc trong `ml/__init__.py`).
   - Thiếu bộ tính **Recall**, **Precision@k**, **Detection Delay** (độ trễ phát hiện), **False Alerts/day**, và bảng báo cáo so sánh **Rule-based vs Isolation Forest vs XGBoost vs Hybrid** (`reports/evaluation_report.*`).

4. **Cầu nối On-chain → Off-chain (Core Innovation của CryptoGuard):**
   - `streaming/detector/enrich.py` đọc Redis key `inflow:risky:{exchange}` để phát hiện tiền từ ví bẩn đổ vào sàn, nhưng **chưa có service nào đọc `canonical.eth.transfers` để ghi vào `inflow:risky:{exchange}`**.

5. **Kiểm thử tự động (`*/tests/`):**
   - **0 file test** trong toàn repo (`streaming/tests/`, `batch/tests/`, `ml/tests/`, `serving/tests/` đều chưa tồn tại).

6. **Tài liệu & Cấu hình còn thiếu:**
   - `infra/trino/catalog/lake.properties` chưa tồn tại (mount bị lỗi trong `docker-compose.yml`).
   - `README.md` đang trống (chỉ có 1 dòng).
   - `scripts/register_schemas.py` và `scripts/check_connectivity.py` chưa có.

### B. Các hạng mục NÂNG CAO & Hoàn thiện Output

7. **Hoàn thiện các Output O2, O4, O5, O6 trên Serving API & Dashboard:**
   - **O2 (Case Modal):** thiếu bảng đầy đủ các feature (`volume_z`, `taker_buy_ratio`, `vwap`, `trade_count`...) và nút cập nhật trạng thái Case (`PATCH /cases/{case_id}`).
   - **O4 (Graph điều tra):** API thiếu `/wallets/{address}/subgraph`, UI mới chỉ vẽ chuỗi hop tuyến tính đơn giản thay vì đồ thị mạng tương tác trực quan (cần bổ sung `wallet_age_hours`, `forwarding_velocity` và trích xuất subgraph nhiều bước).
   - **O5 (Dashboard thị trường):** thiếu API `/market/overview`, `/market/cross-venue` và tab Dashboard hiển thị top coin bất thường, heatmap `volume_z`, so sánh giữa các sàn.
   - **O6 (Báo cáo đánh giá trên UI):** thiếu API `/evaluation/report` và tab hiển thị bảng so sánh các detector trên Dashboard.

8. **Tích hợp nâng cao trong Detector & Ingest:**
   - **Giải thích ML (SHAP / feature gain):** `ml/explain.py` chưa được gọi trong `streaming/detector/enrich.py` (hiện tại alert ML chỉ trả về 1 reason chung chung `MODEL_SCORE`).
   - **Ngữ cảnh tin tức GDELT:** chưa có luồng đưa tin GDELT từ batch/Redis vào Detector để phát hiện `NO_NEWS` / giảm báo nhầm.
   - **Spoofing / Order-book Depth:** thiếu collector `@depth` (`raw.depth.binance`) và `SpoofingDetector` (`SPOOFING_SUSPECTED`).

### C. Các hạng mục phụ thuộc hạ tầng bên ngoài (Vận hành cụm thực tế)

- Triển khai thực tế trên cụm 3–4 VM `k3s` (Longhorn, MetalLB, Strimzi, Flink/Spark Operator) và chạy kịch bản chaos/stress test lấy ảnh Grafana.
- Backfill dữ liệu lịch sử thực tế nhiều tháng từ `data.binance.vision` và `aws-public-blockchain` S3.
- Triển khai các dịch vụ mở rộng tùy chọn ngoài MVP nếu cần: server Neo4j độc lập, Apache Superset, Confluent Schema Registry live, OpenSanctions.

---

## 4. Các lỗi kỹ thuật (Bugs & Mismatches) phát hiện trong mã nguồn hiện tại

1. **`batch/spark/jobs/silver_trades.py`:** Lỗi nghiêm trọng ở `Window.partitionBy("exchange", "trade_id")` — thiếu `"symbol"`. `trade_id` của Binance chỉ duy nhất trong phạm vi từng cặp coin, nên deduplicate thiếu `symbol` sẽ làm rơi mất giao dịch hợp lệ của các cặp khác nhau; thiếu cờ `--include-kafka-sink`; có dòng code chết.
2. **`batch/spark/jobs/silver_token_transfers.py`:** Còn khối code chết `normalized_df = (...).innerJoin(...)`; cần xử lý an toàn trường `value` kích thước lớn hoặc dạng hex.
3. **`ml/datasets.py`:** `load_from_spark_gold()` khởi tạo `SparkSession.builder` thô không qua `build_spark_session()`, nên sẽ không đọc được catalog Iceberg `lake`.
4. **`ml/registry.py`:** Khi chạy với `--no-mlflow` hoặc khi MLflow lỗi, `promote_model_in_redis("1")` vẫn ghi `model:pump:current = models:/pump_detector/1` vào Redis dù model chưa hề được đăng ký.
5. **`streaming/detector/rules.py`:** `CrossVenueRule._share_recorded` và `_alerted` tăng trưởng vô hạn theo thời gian (memory leak).
6. **`streaming/normalizer/flink_job.py`:** Ghi `dlq.trades` bằng DataStream `.sink_to()` trong khi kích hoạt thực thi bằng Table API `StatementSet.execute()` (rủi ro rớt DLQ sink trong PyFlink); DLQ sink thiếu Kafka key=`source`; chưa bật Prometheus metrics server `:9100`.
7. **`streaming/detector/flink_job.py`:** Thiếu `env.enable_checkpointing(...)`; `key_by("exchange:symbol")` làm hỏng `CrossVenueRule` khi `parallelism > 1` (lẽ ra phải key theo `symbol`); cả 3 Kafka sink đều phát `key=None` (vi phạm `docs/data_contracts.md`); bản ghi lỗi bị bỏ qua thay vì đẩy sang `dlq.trades`; chưa bật Prometheus metrics server `:9100`.
8. **`ingest/kafka_connect/s3_sink.json` & `bronze_sink.py`:** `s3_sink.json` dùng `YYYY` (week-year) thay vì `yyyy` (calendar year) trong `path.format`; `bronze_sink.py` dễ crash vòng flush nếu gặp dòng không phải JSON hợp lệ.
9. **`docker-compose.yml` & K8s configs:**
   - `docker-compose.yml` thiếu `kafka-exporter` (làm target trong `prometheus.yml` luôn DOWN), thiếu một số biến môi trường trong `x-app-env`, thiếu `--serve-artifacts` cho MLflow (khiến MLflow 2.17 bỏ qua `--artifacts-destination s3://mlflow/`).
   - `infra/k8s/20-storage/postgres-values.yaml`: `initdb.user: cryptoguard` không có quyền `CREATEDB` trong Bitnami Postgres (phải dùng `postgres`).
   - `infra/docker/flink/Dockerfile`: thiếu các thư viện ML (`mlflow-skinny`, `scikit-learn`, `xgboost`, `numpy`, `pandas`) để Detector Flink load model.
   - `serving/sinks/features_to_mongo.py`: ghi Redis chưa có `try/except` và chưa đặt TTL.
   - `serving/dashboard/app.js`: bộ lọc `symbol` giữa client và server (`deps.py`) lệch logic (substring vs exact match); KPI "Case đang mở" đếm cả case đã đóng.

---

## 5. Nhật ký hoàn thiện (Đã thực hiện & Kiểm chứng ngày 2026-12-05)

### 5.1 Các hạng mục đã bổ sung & sửa lỗi thành công

1. **Sửa lỗi kỹ thuật (Bugs & Mismatches):**
   - `batch/spark/jobs/silver_trades.py`: Sửa khóa khử trùng lặp thành `("exchange", "symbol", "trade_id")`, bổ sung cờ `--include-kafka-sink` và `parse_kafka_canonical_jsonl`.
   - `batch/spark/jobs/silver_token_transfers.py`: Xóa khối code chết `.innerJoin(...)`, hỗ trợ đọc `value` dạng thập phân lớn hoặc hex `0x...`.
   - `ml/datasets.py` & `ml/registry.py`: Dùng `build_spark_session()` có cấu hình Iceberg trong `load_from_spark_gold()`; chặn việc ghi giả `models:/pump_detector/1` vào Redis khi `--no-mlflow` hoặc MLflow lỗi.
   - `streaming/detector/rules.py`: Bổ sung dọn dẹp `_share_recorded` và `_alerted` khi evict `_windows` trong `CrossVenueRule`; thêm ngữ cảnh tin tức `NO_NEWS` / `NEWS_CONTEXT` trong `PumpRule`.
   - `streaming/detector/enrich.py` & `engine.py`: Tích hợp `ml.explain.explain_prediction` vào `ModelScorer` để sinh top-feature reasons; thêm `RedisNewsLookup` / `InMemoryNewsLookup`.
   - `streaming/normalizer/flink_job.py` & `streaming/detector/flink_job.py`: Đưa DLQ vào cùng `StatementSet`, bật `enable_checkpointing(30_000)`, `key_by(base)` để `CrossVenueRule` hoạt động khi `parallelism > 1`, gắn đầy đủ Kafka key theo `docs/data_contracts.md`, khởi chạy Prometheus `:9100`.
   - `ingest/kafka_connect/s3_sink.json` & `bronze_sink.py`: Sửa `YYYY` → `yyyy` trong `path.format`, xử lý an toàn `JSONDecodeError`.
   - Hạ tầng & Serving: Tạo `infra/trino/catalog/lake.properties`, sửa `initdb.user: postgres` trong `postgres-values.yaml`, thêm `--serve-artifacts` cho MLflow, thêm `kafka-exporter` & env vars trong `docker-compose.yml`, thêm thư viện ML vào `infra/docker/flink/Dockerfile`, bọc `try/except` + TTL 24h ghi Redis trong `features_to_mongo.py`.

2. **Bổ sung các module còn thiếu:**
   - **Tầng Gold & Graph (`batch/`):** Hoàn thiện 6 job (`gold_symbol_features.py`, `gold_wallet_edges.py`, `gold_wallet_risk.py`, `gold_pump_cases.py`, `dq_daily.py`, `elliptic_validate.py`); nâng cấp `batch/graph/taint.py` thêm `wallet_age_hours`, `forwarding_velocity`, `extract_wallet_subgraph`, `sync_wallet_risk_to_redis`.
   - **Airflow DAGs (`batch/airflow/dags/`):** Tạo đủ 3 DAG (`daily_bronze_ingest.py`, `daily_lakehouse_etl.py`, `gdelt_15m_ingest.py`).
   - **Cầu nối On-chain → Off-chain & Depth/Spoofing:** Tạo `streaming/eth_inflow_tracker.py` (ghi Redis `inflow:risky:{exchange}` + xử lý reorg retract), `ingest/collectors/binance_depth.py`, và `streaming/detector/spoofing.py`.
   - **Khung đánh giá O6 (`ml/evaluation/`):** Tạo `metrics.py` và `evaluate_alerts.py` tính Recall, Precision@k, Detection Delay, False Alerts/ngày và sinh báo cáo so sánh Rule vs ML.
   - **Serving API & Dashboard (`serving/`):** Bổ sung `GET /wallets/{address}/subgraph`, `PATCH /cases/{case_id}`, `GET /market/overview`, `GET /market/cross-venue`, `GET /evaluation/report`, lọc `symbol` theo regex không phân biệt hoa/thường; nâng cấp Dashboard với bảng Feature trong modal O2, đồ thị tương tác Canvas O4, tab Thị trường O5 và tab Đánh giá Mô hình O6.
   - **Scripts & Docs & Tests:** Tạo `scripts/register_schemas.py`, `scripts/check_connectivity.py`, `pyproject.toml`, cập nhật `README.md`, `docs/data_contracts.md`, và bộ 5 file test (`19` test cases).

### 5.2 Tiến độ Trước vs Sau khi hoàn thiện

| Phân hệ / Output | Trước | Sau | Trạng thái hiện tại |
|---|---:|---:|---|
| Hạ tầng & Docker/K8s (`infra/`, `docker-compose.yml`) | 80% | **95%** | Sẵn sàng về mặt mã nguồn & manifests (Trino catalog, MLflow artifacts, Postgres initdb, Flink ML libs đã sửa) |
| Contracts & Scripts (`common/`, `config/`, `scripts/`) | 85% | **100%** | Đầy đủ schema, topic, `register_schemas.py`, `check_connectivity.py` |
| Ingest & Replay (`ingest/`) | 80% | **95%** | Đủ 6 collector (gồm `binance_depth`), `bronze_sink`, `replay`, `synthetic_pump` |
| Streaming Normalizer & Detector (`streaming/`) | 70% | **95%** | Đủ 4 sàn + ETH, `eth_inflow_tracker`, `spoofing`, Flink checkpoint & key_by chuẩn |
| Batch, Lakehouse, Graph & Airflow (`batch/`) | 45% | **95%** | Đủ 6 Bronze ingester, 5 Silver, 6 Gold/Validation, 3 Airflow DAGs, `taint.py` nâng cấp |
| ML & Đánh giá O6 (`ml/`) | 55% | **100%** | Đủ Isolation Forest, XGBoost, Explainability, MLflow Registry, Evaluation O6 |
| Serving API & Dashboard (`serving/`) | 65% | **95%** | Đủ O1, O2, O3, O4, O5, O6, O7 trên FastAPI + Dashboard `/ui` |
| Kiểm thử tự động (`*/tests/`) & `README.md` | 5% | **100%** | 19/19 unit & integration tests pass offline; tài liệu đầy đủ |

### 5.3 Kết quả kiểm chứng đã chạy thực tế

- **`pytest` (`.\.venv\Scripts\pytest.exe -v`):** **19/19 passed** (0 failed) trong 3.02s.
- **Huấn luyện ML (`--synthetic --no-mlflow`):**
  - Isolation Forest (`ml.train_isolation_forest`): `pr_auc=1.0`, `roc_auc=1.0`, `f1=1.0`, `threshold=0.7088`.
  - XGBoost (`ml.train_xgboost`): `pr_auc=1.0`, `roc_auc=1.0`, `f1=1.0`, `threshold=0.95`.
- **Đánh giá mô hình Output O6 (`ml.evaluation.evaluate_alerts --demo`, trên 450 cửa sổ test tách theo thời gian, 29 vụ pump):**

| Detector | Recall | Precision | F1 | P@5 | P@10 | Delay Median | Delay p95 | False Alerts/ngày |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Rule-based (MVP) | 1.0000 | 1.0000 | 1.0000 | 1.0000 | 1.0000 | 65.3s | 65.3s | 0.00 |
| Isolation Forest | 0.9655 | 1.0000 | 0.9825 | 1.0000 | 1.0000 | 65.3s | 65.3s | 0.00 |
| XGBoost | 1.0000 | 1.0000 | 1.0000 | 1.0000 | 1.0000 | 65.3s | 65.3s | 0.00 |
| Hybrid (Rule + XGBoost) | 1.0000 | 1.0000 | 1.0000 | 1.0000 | 1.0000 | 65.3s | 65.3s | 0.00 |

- **Kiểm chứng đồ thị dòng tiền (`batch.spark.jobs.elliptic_validate --demo`, 180 nút, 45 nút rửa tiền đa bước):**
  - **Taint Multi-hop + PageRank (CryptoGuard):** `ROC-AUC = 1.0000`, `PR-AUC = 1.0000`, `Precision@25 = 1.0000`.
  - **Baseline 1-hop Neighbor:** `ROC-AUC = 0.6667`, `PR-AUC = 0.5000`, `Precision@25 = 0.6000`.
- **Kiểm tra Avro Schema (`scripts.register_schemas --dry-run`):** `alert.v1.avsc` (17 trường) và `canonical_trade.v2.avsc` (16 trường) đều hợp lệ.

### 5.4 Những hạng mục còn lại phụ thuộc hạ tầng / vận hành thực tế

Phần mã nguồn và kiểm thử offline của dự án đã hoàn thiện, các bước sau chỉ thực hiện khi triển khai trên cụm VM/Docker thật có kết nối mạng và lưu trữ:
1. **Triển khai cụm Kubernetes thực tế:** Cài đặt k3s trên 3–4 VM (`infra/k8s/00-cluster/`), build & push Docker images (`python-app`, `flink`, `spark`, `airflow`, `mlflow`), chạy end-to-end trên cụm.
2. **Nạp & replay dữ liệu lịch sử thật quy mô lớn:** Backfill nhiều tháng từ `data.binance.vision`, `aws-public-blockchain`, Sapienza `pump-and-dump-dataset` và Kaggle Elliptic CSV để đo benchmark thật trên Spark/Iceberg.
3. **Diễn tập chịu lỗi & đo tải (Chaos + Stress test):** Chạy `infra/k8s/60-chaos/*.sh` và replay tốc độ x100 để chụp ảnh biểu đồ Grafana O7 & O8 cho báo cáo/slide bảo vệ.
4. **Dịch vụ mở rộng tùy chọn ngoài MVP (nếu cần):** Triển khai thêm server Neo4j độc lập, Apache Superset, Confluent Schema Registry live hoặc nguồn OpenSanctions.

