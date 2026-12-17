# CryptoGuard R4: Batch, Lakehouse & Graph — Công nghệ sử dụng, lợi ích và giải thích chi tiết

> Phạm vi: phần việc của R4 (thư mục `batch/`, `contracts/reference/*.csv`, `docs/source-notes.md`).
> Trạng thái: pha local (cụm kind), số liệu đo ngày 2026-11-23 → 2026-11-30 trên branch `thai`.
> Luồng nâng cao (streaming, cổng chất lượng, bảo trì, BAT-15…17): [STREAMING.md](STREAMING.md).
> Hướng dẫn chạy từng bước: [batch/README.md](README.md). Nguồn dữ liệu chi tiết: [docs/source-notes.md](../docs/source-notes.md).

## Mục lục

1. [R4 làm gì trong CryptoGuard](#1-r4-làm-gì-trong-cryptoguard)
2. [Sơ đồ luồng dữ liệu](#2-sơ-đồ-luồng-dữ-liệu)
3. [Bảng công nghệ và lợi ích](#3-bảng-công-nghệ-và-lợi-ích)
4. [Kiến trúc Lakehouse Bronze → Silver → Gold](#4-kiến-trúc-lakehouse-bronze--silver--gold)
5. [Giải thích chi tiết từng phần (BAT-01 … BAT-14)](#5-giải-thích-chi-tiết-từng-phần)
6. [Thuật toán graph và công thức điểm rủi ro ví](#6-thuật-toán-graph-và-công-thức-điểm-rủi-ro-ví)
7. [Nguyên tắc thiết kế xuyên suốt](#7-nguyên-tắc-thiết-kế-xuyên-suốt)
8. [Kết quả kiểm chứng trên cụm](#8-kết-quả-kiểm-chứng-trên-cụm)
9. [Vấn đề gặp phải và cách xử lý](#9-vấn-đề-gặp-phải-và-cách-xử-lý)
10. [Hạn chế và hướng phát triển](#10-hạn-chế-và-hướng-phát-triển)

---

## 1. R4 làm gì trong CryptoGuard

CryptoGuard phát hiện thao túng thị trường crypto (pump-and-dump) và rửa tiền on-chain. Hệ thống có hai nhánh:

- **Real-time** (R2, R3): Kafka + Flink đọc giao dịch live, tính feature theo phút và bắn cảnh báo.
- **Batch** (R4): lưu toàn bộ lịch sử vào một **lakehouse**, rồi tạo ra "tri thức nền" mà nhánh real-time và
  phần ML/serving (R5) cần:

| R4 cung cấp | Ai dùng | Dùng để làm gì |
|---|---|---|
| Lịch sử giao dịch sạch (`silver.trades`, `silver.onchain_transfers`) | R3, R5 | Kiểm tra parity, train model |
| Baseline volume theo giờ (Redis `baseline:*`) | Detector R3 | Tính `volume_z`: phút hiện tại bất thường bao nhiêu so với bình thường |
| Nhãn (`silver.labels`): OFAC, darklist, vụ pump | Graph R4, R5 | Ground truth, ví "xấu" làm điểm xuất phát |
| `gold.pump_cases` | R5 (đánh giá O6) | Danh sách vụ pump thật để chấm detector |
| Đồ thị ví + điểm rủi ro (`gold.wallet_risk`, Redis, Mongo) | R3 (luồng), R5 (API O3) | Biết một ví có dính tiền bẩn không |
| Báo cáo chất lượng dữ liệu (`gold.data_quality_daily`) | R5 (O7) | Đếm bản ghi, lỗi, trùng, thiếu theo ngày và nguồn |

## 2. Sơ đồ luồng dữ liệu

```
 Nguồn công khai                      Airflow (lập lịch, R4)              Spark trên Kubernetes (R4)
 ───────────────                      ──────────────────────              ──────────────────────────
 data.binance.vision  ──┐
 OFAC SDN.XML         ──┼──▶  DAG tải file, kiểm checksum  ──▶  BRONZE (MinIO, file gốc, bất biến)
 darklist, pump CSV   ──┤                                              │
 AWS Public Blockchain ─┘  (Spark đọc thẳng, ẩn danh) ────────────────┤
                                                                       ▼
                                                     SILVER (Iceberg: sạch, có kiểu, không trùng)
                                                     trades · minute_price · onchain_transfers · labels
                                                                       │
                                                                       ▼
                                                     GOLD (Iceberg: feature, baseline, graph, risk, DQ)
                                                                       │
                                     ┌─────────────────────────────────┼──────────────────────┐
                                     ▼                                 ▼                      ▼
                          Redis baseline:* , wallet_risk:*   MongoDB wallet_risk      gold.data_quality_daily
                          exchange_wallet:*  → detector R3   → API/dashboard R5       → báo cáo O7
```

Metadata của các bảng Iceberg (bảng nào, snapshot nào, file nào) nằm trong **PostgreSQL** (JDBC catalog).
Dữ liệu thật (file Parquet) nằm trên **MinIO** qua giao thức S3.

## 3. Bảng công nghệ và lợi ích

| Công nghệ (version) | Vai trò trong R4 | Lợi ích (vì sao chọn) |
|---|---|---|
| **Apache Spark 3.5.3** (PySpark, Scala 2.12, Java 17) | Engine xử lý batch: parse file, join, MERGE, đồ thị | Xử lý phân tán, cùng một code chạy được từ laptop (local mode) đến cụm nhiều executor; API DataFrame + SQL; tích hợp sẵn Iceberg và S3 |
| **Spark Operator 2.6.0** (Kubeflow) | Chạy mỗi job Spark thành một `SparkApplication` trên Kubernetes | Job là một object K8s khai báo (YAML): có trạng thái, log, tự dọn pod; Airflow chỉ cần tạo object và chờ |
| **Apache Iceberg 1.6.1** | Định dạng bảng cho Silver/Gold | **ACID** trên object storage; `MERGE INTO` (upsert) để chạy lại không bị trùng; partition ẩn (`days(ts)`) nên câu lọc không cần biết cách chia; snapshot và time-travel; đổi schema an toàn; đọc được bằng Spark, Trino, Flink |
| **Iceberg JDBC catalog trên PostgreSQL** | Lưu metadata bảng | Không cần Hive Metastore (đỡ một dịch vụ); Postgres đã có sẵn trong cụm; commit metadata là transaction |
| **MinIO** (S3 API), `hadoop-aws` 3.3.4 (s3a) | Object storage cho Bronze và file dữ liệu Iceberg | API S3 chuẩn, chạy trên máy nhóm (ADR-0007: không cloud); mở rộng theo chiều ngang |
| **Apache Airflow 2.10.5** (Helm chart 1.16.0, LocalExecutor) | Lập lịch và điều phối: tải → Bronze → submit Spark → export | DAG viết bằng Python; retry, backfill, tham số theo lần chạy; `airflow dags test` chạy cả DAG mà không cần bật lịch |
| **Kubernetes (kind)** | Nền chạy mọi thứ (do R1 dựng) | Giống môi trường cloud thật (GKE) ngay trên một máy; namespace tách theo thành phần |
| **Docker images** `cg-batch` (Spark + jar), `cg-airflow` | Đóng gói code và jar | Jar Iceberg/hadoop/Postgres được "nướng" sẵn vào image nên pod không tải lại mỗi lần chạy; version khóa cứng, có test kiểm |
| **pandas 2 + PyArrow** (`mapInPandas`, `applyInPandas`) | Gọi hàm Python thuần trên từng lô dữ liệu trong Spark | Dùng lại **chính hàm** feature của detector Flink (R3) nên batch và stream ra cùng một con số; Arrow chuyển dữ liệu JVM ↔ Python nhanh, không qua từng dòng |
| **Redis 7** (`redis-py`) | Kho key-value cho detector: `baseline:*`, `wallet_risk:*`, `exchange_wallet:*` | Đọc dưới 1 ms cho luồng real-time; TTL tự hết hạn dữ liệu cũ (3 ngày) |
| **MongoDB 7** (`pymongo`) | Collection `wallet_risk` cho API/dashboard R5 | Document JSON khớp contract `wallet_risk.v1`; truy vấn theo `_id` = địa chỉ ví; dễ thêm field |
| **boto3** | Liệt kê, upload file Bronze (S3 API) | Client S3 chuẩn, dùng được với MinIO |
| **certifi** | Bộ chứng chỉ CA khi tải HTTPS | Kiểm chứng chỉ đầy đủ kể cả root CA mới (xem §9) |
| **JSON Schema** (`contracts/schemas`, `cryptoguard_common.contracts.validate`) | Hợp đồng dữ liệu giữa các thành viên | Mỗi producer được test đầu ra theo schema, nên thay đổi phá vỡ consumer bị bắt ngay trong CI |
| **pytest, ruff** | Kiểm thử và lint | 155 test (có test chạy Spark local thật); code style thống nhất |

### Vì sao không dùng các lựa chọn khác

| Phương án khác | Lý do không chọn |
|---|---|
| Delta Lake / Hudi | Iceberg trung lập với engine (Spark, Flink, Trino đều đọc tốt), catalog JDBC đơn giản; Delta mạnh nhất khi đi cùng Databricks |
| Hive Metastore | Thêm một dịch vụ Java nặng; JDBC catalog đủ cho quy mô dự án |
| GraphFrames | Cần thêm jar vào image và phụ thuộc phiên bản Spark; thuật toán chỉ cần 3 vòng taint + 10 vòng PageRank, viết bằng join DataFrame lặp là đủ và kiểm được với bản tham chiếu |
| Spark Structured Streaming cho nhãn, baseline, graph | Batch theo ngày là đủ. Riêng giao dịch live đã có job streaming từ BAT-15 ([STREAMING.md](STREAMING.md)); cảnh báo vẫn do Flink (R3) |
| Tải AWS về rồi mới xử lý | Spark đọc thẳng bucket công khai của AWS (ẩn danh), chỉ ghi phần token được theo dõi vào Bronze: đỡ một bản sao 352 MB |

## 4. Kiến trúc Lakehouse Bronze → Silver → Gold

**Lakehouse** = dữ liệu nằm trên object storage rẻ như data lake, nhưng có bảng ACID, schema và SQL như data
warehouse. Mô hình "medallion" chia ba tầng:

| Tầng | Nội dung | Quy tắc | Vì sao |
|---|---|---|---|
| **Bronze** | File gốc y như lúc tải (`.zip`, `.xml`, `.json`, `.csv`, Parquet), kèm metadata `sha256` và `source-url` | **Bất biến**: cùng sha256 → bỏ qua; khác sha256 → báo `conflict`, không ghi đè | Luôn có thể tính lại Silver/Gold từ đầu; chứng minh nguồn gốc dữ liệu |
| **Silver** | Bảng Iceberg đã parse, chuẩn hóa kiểu, quy đổi USD, khử trùng | `MERGE INTO` theo khóa (`event_id`, `label_id`, …): chạy lại không thêm dòng | Một "sự thật" sạch, dùng chung cho mọi phân tích |
| **Gold** | Bảng phục vụ: feature, baseline, graph, risk, data quality | `MERGE` hoặc ghi đè đúng partition của ngày chạy | Tối ưu cho người dùng cuối (detector, ML, dashboard) |

Danh sách bảng (định nghĩa trong [batch/ddl/iceberg_tables.sql](ddl/iceberg_tables.sql), là contract của batch):

| Bảng | Partition | Nguồn |
|---|---|---|
| `silver.trades` | `days(event_ts)`, `exchange` | binance.vision trades (+ Kafka archive) |
| `silver.minute_price` | `days(minute_ts)` | binance.vision klines 1m (`<COIN>USDT`) |
| `silver.onchain_transfers` | `days(block_ts)`, `token_symbol` | AWS Public Blockchain ETH `token_transfers` |
| `silver.labels` | `source` | OFAC, darklist, pump dataset |
| `gold.symbol_features_1m` | `days(window_start)`, `exchange` | `silver.trades` |
| `gold.symbol_baseline` | `as_of_date` | `gold.symbol_features_1m` |
| `gold.pump_cases` | – | `pump_events_candidates.csv` + labels |
| `gold.wallet_edges` | `as_of_date` | `silver.onchain_transfers` |
| `gold.wallet_risk` | `as_of_date` | edges + labels + ví sàn |
| `gold.data_quality_daily` | `dt` | đếm lại từ Bronze |

## 5. Giải thích chi tiết từng phần

Mỗi phần theo cùng một khung: **mục đích → làm thế nào → công nghệ → kết quả đo**.

### BAT-01 — Khảo sát nguồn dữ liệu (spike)
- **Mục đích:** biết dữ liệu thật trông thế nào trước khi viết pipeline.
- **Làm thế nào:** tool `cg_batch.tools.source_spike` đo kích thước, schema, đơn vị timestamp; tool
  `pump_candidates` gửi HEAD request tới binance.vision cho từng vụ pump để biết vụ nào còn dữ liệu.
- **Phát hiện chính** (ghi trong `docs/source-notes.md`): file 2020 dùng **ms**, file 2026 dùng **µs**;
  địa chỉ trong AWS bị pad thành 66 ký tự; `value` của token có giá trị rác tới 1e202; mọi vụ pump đều trên
  cặp `SYM/BTC` nên phải quy đổi sang USD.
- **Kết quả:** 314/318 vụ pump Binance có dữ liệu; 127 địa chỉ EVM trong OFAC.

### BAT-02 — Spark + Iceberg chạy được ở local và trên cụm
- **Mục đích:** nền móng: một SparkSession biết catalog Iceberg và MinIO.
- **Làm thế nào:** `cg_batch.spark_session` dựng toàn bộ config từ `config/*.yaml` (endpoint, bucket, catalog),
  credentials lấy từ biến môi trường/secret. Job `apply_ddl` tạo 11 bảng (`IF NOT EXISTS`, chạy lại an toàn),
  `--smoke` ghi/đọc/xóa một bảng tạm.
- **Công nghệ:** Spark 3.5.3, Iceberg 1.6.1, `hadoop-aws` 3.3.4 + `aws-java-sdk-bundle` 1.12.262, JDBC Postgres
  42.7.3. Bộ version này được kiểm chung và khóa bằng test (image và code phải trùng version).
- **Lợi ích:** cùng code chạy trên laptop (để debug) và trên Kubernetes (để chạy thật).

### BAT-03 — DAG tải dữ liệu vào Bronze
- **Mục đích:** tải file binance.vision một cách **tăng dần** và **idempotent**.
- **Làm thế nào:** DAG `binance_vision_daily`: `plan` (watchlist × ngày, hoặc theo vụ pump = ngày pump + 7 ngày
  trước làm baseline) → `download_to_bronze` (stream file, tính sha256, so với `.CHECKSUM` của Binance, upload
  với metadata) → `summarize`. `data_budget` trong config chặn tải quá nhiều (≤ 20 symbol, ≤ 30 ngày) trừ khi
  lần chạy bật `allow_over_budget`.
- **Lợi ích:** chạy lại bao nhiêu lần cũng không tải lại file đã có; file hỏng bị phát hiện bằng checksum.

### BAT-04 — Bronze → `silver.trades` (kèm giá USD)
- **Mục đích:** bảng giao dịch sạch, không trùng, có giá trị USD.
- **Làm thế nào:** `mapInPandas` gọi parser thuần (`cg_batch.silver`) trên từng lô; khử trùng theo `event_id`;
  `MERGE INTO`. Giá USD lấy từ `silver.minute_price` (klines 1 phút của `BTCUSDT`, …) theo đúng phút giao dịch;
  giao dịch lưu trước khi có giá sẽ được điền ở lần chạy sau.
- **Kết quả:** vụ GTO-BTC (8 ngày): 5.132 trade; chạy lại 0 dòng mới; ngày pump volume $164k so với $12k–72k.

### BAT-05 — Feature theo phút và baseline cho detector
- **Mục đích:** tính lại feature lịch sử **giống hệt** detector real-time, và tạo baseline volume theo giờ.
- **Làm thế nào:** `applyInPandas` gọi `cryptoguard_common.features.window_features` — **chính hàm** mà Flink
  detector của R3 dùng (có parity test). Baseline của ngày D dùng `detector.baseline_days` ngày trước D (phút
  không có giao dịch tính là 0 USD). Export Redis `baseline:<symbol>:<exchange>:<giờ>`, TTL 3 ngày.
- **Lợi ích:** không có chuyện "batch tính một kiểu, stream tính một kiểu".
- **Kết quả:** GTO-BTC 8 ngày → 2.236 dòng feature, `volume_z` cao nhất ngày pump = 296; 48 key baseline.

### BAT-06 — Nhãn: OFAC, darklist, vụ pump
- **Mục đích:** biết ví nào "xấu" và từ khi nào; danh sách vụ pump để đánh giá.
- **Làm thế nào:** DAG `labels_refresh` lưu snapshot mỗi ngày (OFAC, darklist) hoặc theo commit (pump dataset)
  vào Bronze. Job `labels` đọc **toàn bộ snapshot**: `valid_from` = snapshot đầu tiên có địa chỉ, `valid_to` =
  snapshot đầu tiên không còn (OFAC không công bố ngày đưa vào danh sách, nên phải tự dựng lại từ lịch sử).
  Độ tin cậy theo nguồn nằm trong config: OFAC 1.0, pump 0.9, manual 0.8, darklist 0.6.
- **Kết quả:** 1.666 nhãn (OFAC 127 ví, darklist 652, pump 887); `gold.pump_cases` 318 vụ (314 có dữ liệu).

### BAT-07 — Giao dịch token Ethereum từ AWS
- **Mục đích:** dữ liệu on-chain để dựng đồ thị dòng tiền.
- **Làm thế nào:** Spark đọc thẳng `s3://aws-public-blockchain/v1.0/eth/token_transfers/date=D/` bằng cấu hình
  s3a **riêng cho bucket đó** (ẩn danh, region us-east-2) trong khi các bucket khác vẫn đi MinIO. Chỉ giữ token
  trong `token_registry` (USDC, USDT, WETH, …) và ghi một lần vào Bronze. Hàm thuần `cg_batch.onchain`: chuẩn hóa
  địa chỉ 66 → 42 ký tự, chia `decimals`, quy USD theo giá phút gần nhất ≤ thời điểm block (nhìn lùi tối đa
  5 phút; stablecoin = 1 USD; WETH = giá ETH). DAG chạy tay, giới hạn 1 ngày (`data_budget.max_eth_days`).
- **Kết quả (2026-11-20):** đọc 351,8 MB, Bronze sau lọc 172 MB; 1.674.615 giao dịch (USDC 683k, USDT 706k,
  WETH 285k), 0 bị loại, 0 thiếu giá USD.

### BAT-08 — `gold.wallet_edges`
- **Mục đích:** đồ thị có hướng ví → ví.
- **Làm thế nào:** gộp giao dịch theo (from, to, token): tổng USD, số lần, lần đầu/cuối.
- **Kết quả:** 771.970 cạnh, 464.214 ví trong một ngày.

### BAT-09 — Taint, PageRank, điểm rủi ro, export
- **Mục đích:** điểm rủi ro cho mọi ví, đưa lên Redis (detector) và Mongo (API).
- **Làm thế nào:** chi tiết ở §6. Mỗi thuật toán có một bản **tham chiếu Python thuần** (`cg_batch.graph.risk`,
  `taint.py`) và một bản **Spark** (`spark_graph.py`); test chạy cả hai trên cùng một đồ thị và so từng con số.
- **Kết quả:** 464.214 ví có điểm; Redis 629 `wallet_risk:*` + 263 `exchange_wallet:*`; Mongo 629 document.

### BAT-10 — Kiểm chứng thuật toán trên Elliptic
- **Mục đích:** chứng minh taint tốt hơn baseline đơn giản trên một bộ dữ liệu có nhãn thật (Bitcoin).
- **Làm thế nào:** với mỗi time step, lộ 30 % giao dịch illicit làm seed, chấm điểm phần còn lại bằng taint,
  hops, degree, random; so sánh **ROC AUC** và **precision@k**.
- **Dữ liệu:** 46.564 giao dịch có nhãn (4.545 illicit), 234.355 cạnh, 48 time step dùng được; lộ 30 %, lặp 5 lần.
  *Coverage* = tỷ lệ giao dịch illicit bị ẩn mà taint chạm tới (taint > 0).

| Cấu hình (chiều, số hop) | Coverage | taint AUC / P@k | hops AUC / P@k | degree AUC / P@k | random AUC / P@k |
|---|---|---|---|---|---|
| **forward, 3** (= production) | 0,109 | **0,549** / 0,187 | 0,549 / 0,187 | 0,380 / 0,036 | 0,501 / 0,143 |
| reverse, 3 | 0,115 | 0,548 / 0,191 | 0,547 / 0,191 | 0,380 / 0,036 | 0,501 / 0,143 |
| forward, 6 | 0,129 | 0,559 / 0,203 | 0,558 / 0,203 | 0,380 / 0,036 | 0,501 / 0,143 |
| both, 3 | 0,682 | **0,788** / 0,604 | 0,769 / 0,523 | 0,380 / 0,036 | 0,501 / 0,143 |
| both, 6 | 0,912 | **0,838** / 0,611 | 0,788 / 0,523 | 0,380 / 0,036 | 0,501 / 0,143 |

- **Đọc kết quả:** taint luôn tốt hơn degree và random, và tốt hơn hops khi chạm được tới node (trọng số theo tỷ
  lệ tiền giúp xếp hạng tốt hơn). Chỉ đi xuôi dòng tiền thì taint chỉ chạm ~11 % node illicit bị ẩn, nên AUC
  chỉ 0,55; coi cạnh hai chiều thì AUC 0,79–0,84, precision@k ≈ 0,60 (gấp hơn 4 lần random): các giao dịch
  illicit trong Elliptic liên kết với nhau theo cả hai hướng.
- **Quyết định:** production giữ chiều xuôi (ý nghĩa "đã nhận tiền bẩn"); đề xuất v1.2 (cần R3/R5 duyệt): thêm
  điểm "upstream exposure" (taint ngược) thành feature/lý do riêng, không trộn vào `risk_score`. Elliptic là đồ
  thị giao dịch Bitcoin, Ethereum là đồ thị tài khoản, nên đây là kiểm chứng thuật toán, chưa phải kiểm chứng điểm
  rủi ro trên Ethereum.

### BAT-13 — Danh sách ví sàn giao dịch
- **Mục đích:** ví sàn nhận tiền từ mọi người, nếu để taint lan qua thì cả mạng lưới sẽ "bẩn" giả.
- **Làm thế nào:** tool `cg_batch.tools.exchange_wallets` chép địa chỉ từ file proof-of-reserves trên
  DefiLlama-Adapters, link cố định theo commit; mỗi dòng có `source_url` công khai, **không gõ tay địa chỉ nào**.
- **Kết quả:** 263 ví OKX; ví sàn bị chặn lan taint và bị giới hạn risk ≤ 0,3.

### BAT-14 — Báo cáo chất lượng dữ liệu
- **Mục đích:** O7: mỗi nguồn mỗi ngày có bao nhiêu bản ghi, bao nhiêu hợp lệ, trùng, lỗi schema, symbol lạ,
  khoảng trống (gap), sự kiện trễ, DLQ, độ trễ p95.
- **Làm thế nào:** đếm lại từ Bronze bằng **cùng parser** với Silver, nên chạy lại cho cùng kết quả; gap của
  trade = id liên tiếp bị hụt, gap của kline = phút thiếu trong 1.440 phút; `MERGE` theo (dt, source).
- **Kết quả:** GTO-BTC: 416 / 2.296 trade, 1.440 phút, 0 lỗi, 0 gap; `aws_eth` 1.674.615 khớp Silver.

## 6. Thuật toán graph và công thức điểm rủi ro ví

**Taint (lây nhiễm theo dòng tiền).** Ví seed (có nhãn xấu) có taint 1.0. Mỗi vòng, taint của ví v là:

```
taint(v) = min(1, decay × Σ taint(u) × usd(u→v) / Σ usd(*→v))      decay = 0.5, tối đa 3 vòng (3 hop)
```

Nghĩa là: tỷ lệ tiền vào v đến từ nguồn bẩn, giảm một nửa sau mỗi bước. Ví sàn **nhận** taint nhưng **không
truyền tiếp** (tránh cả sàn bị nhiễm). Trên Spark, mỗi vòng là một phép join cạnh với bảng taint hiện tại rồi
group theo ví đích; `localCheckpoint()` sau mỗi vòng để kế hoạch thực thi không phình to.

**Hops tới ví xấu gần nhất.** BFS từ các seed, tối đa 3 bước, không đi qua ví sàn; trả về ví xấu gần nhất và
nguồn nhãn của nó (để giải thích "vì sao ví này rủi ro").

**PageRank** (damping 0.85, 10 vòng, khối lượng của ví không có cạnh ra được chia đều) và **fan-in/fan-out,
tổng USD vào/ra, lần đầu/cuối xuất hiện**: là feature cho model của R5, **chưa đưa vào điểm** vì Ethereum
không có ground truth để học trọng số.

**Công thức risk v1.1** (tham số trong `config/base.yaml` → `graph`):

```
risk = label_score (độ tin cậy cao nhất của nhãn)   nếu ví là seed    → ví OFAC = 1.0, darklist = 0.6
     = taint_score                                   nếu không
     → min(risk, 0.3)                                nếu là ví sàn
Export: Redis wallet_risk:<địa chỉ> khi risk ≥ 0.1 (TTL 3 ngày) · Mongo khi risk ≥ 0.01
```

Vì sao seed dùng `label_score` thay vì taint 1.0: nếu không, ví darklist (độ tin cậy 0.6) luôn bị đẩy lên 1.0,
ngang với ví bị Bộ Tài chính Mỹ trừng phạt.

## 7. Nguyên tắc thiết kế xuyên suốt

| Nguyên tắc | Cách áp dụng | Lợi ích |
|---|---|---|
| **Pure logic, thin engine** | Parse, feature, taint, risk, đếm DQ là hàm Python thuần có unit test; Spark/Airflow chỉ nối I/O | Test nhanh không cần cụm; Spark được so với bản tham chiếu |
| **Idempotent** | Bronze theo sha256; Silver `MERGE` theo khóa; Gold ghi đè đúng partition | Chạy lại, retry, backfill không sinh trùng |
| **Incremental** | Chỉ tải file chưa có; chỉ điền giá USD còn thiếu | Tiết kiệm băng thông và thời gian |
| **Config, không hằng số** | Ngưỡng, decay, TTL, budget, RAM Spark đọc từ `config/*.yaml` qua `load_config()` | Đổi máy (laptop → máy demo `ha`) không sửa code |
| **Contract là luật** | JSON Schema + DDL; test validate đầu ra | Năm người làm song song không phá nhau |
| **Thời gian = µs UTC** | Mọi `*_ts_us` là số nguyên epoch micro giây | Không lỗi múi giờ; xử lý được cả file ms (2020) lẫn µs (2025+) |
| **Data budget** | Giới hạn symbol, số ngày, số ngày ETH; vượt phải bật cờ | Không lỡ tải hàng trăm GB trên máy local |
| **Không bịa dữ liệu** | Địa chỉ ví sàn chỉ chép từ nguồn có link; chỗ chưa chắc ghi `# VERIFY:` | Kết quả truy được nguồn gốc |
| **Không lộ secret** | Credentials qua secret `cg-batch-env`; `job_env` lọc khóa bí mật khi chuyển sang pod | An toàn khi commit và chia sẻ |

## 8. Kết quả kiểm chứng trên cụm

Tất cả chạy bằng `airflow dags test` trong pod scheduler (DAG vẫn paused, không tự chạy theo lịch):

| DAG / job | Dữ liệu | Kết quả | Thời gian |
|---|---|---|---|
| `binance_vision_daily` → `silver_trades` | GTO-BTC, 8 ngày | 5.132 trade, chạy lại 0 dòng mới | 39 s |
| `binance_vision_daily` → `gold_features` | như trên | 2.236 feature, 48 baseline Redis | 36 s |
| `labels_refresh` | OFAC 29,7 MB, darklist 98 KB, pump 37 KB | 1.666 nhãn, 318 vụ pump | 27 s |
| `aws_eth_transfers_daily` → `silver_onchain` | ETH 2026-11-20 | 1.674.615 giao dịch | 120 s |
| `aws_eth_transfers_daily` → `wallet_graph` | như trên | 771.970 cạnh, 464.214 ví, export Redis/Mongo | 378 s |
| `data_quality_daily` | GTO-BTC + ETH | số đếm khớp Silver | 33–58 s |
| `cg_batch.graph.elliptic` (host) | Elliptic, 5 cấu hình | taint AUC 0,549 (xuôi) → 0,838 (hai chiều, 6 hop) | 13 s / cấu hình |

Kiểm thử: **155 test** pass (có test Spark local thật cho parity Silver, graph, DQ), `ruff` sạch.
Tài nguyên: 1 driver 1 GB + 1 executor 2 GB, trên Docker Desktop 8 GB.

## 9. Vấn đề gặp phải và cách xử lý

| Vấn đề | Nguyên nhân | Cách xử lý |
|---|---|---|
| Executor bị kill (exit 137) khi xử lý ETH | RAM job bị cố định 1 GB trong code, bỏ qua config 2 GB | `spark_k8s.resources(cfg)` lấy RAM từ `spark.*` cho mọi DAG; có test |
| Tải OFAC lỗi `CERTIFICATE_VERIFY_FAILED` | Kho CA Debian trong image thiếu root "Sectigo Public Server Authentication Root R46" | Dùng bộ CA `certifi` (có root này), **vẫn bật kiểm chứng chỉ**; có test chặn tắt kiểm tra |
| `volume_z` luôn null cho cặp BTC | Cặp pump định giá bằng BTC, không phải USD | Tải thêm klines `BTCUSDT` 1 phút, quy đổi trong Silver |
| Timestamp lệch 1000 lần | Binance đổi từ ms sang µs từ 2025 | Parser tự nhận đơn vị theo độ lớn, có test cả hai |
| Địa chỉ AWS dài 66 ký tự | Cột được pad thành 32 byte | `evm.normalize_address` cắt về 20 byte |
| Image MinIO bị gỡ khỏi Docker Hub, Airflow chart ≥ 1.17 sang Airflow 3 | Thay đổi bên ngoài | Báo R1; khóa chart 1.16.0 (Airflow 2.10.5) |
| Biến service K8s `CG_*_SVC_*` lọt vào pod Spark | Kubernetes tự tạo biến cho mỗi Service tên `cg-*` | `job_env` chỉ chuyển biến mà `load_config` đọc (`CG_PROFILE`, `CG_<SECTION>__<KEY>`) |

## 10. Hạn chế và hướng phát triển

- **Taint chưa lan trên dữ liệu thật:** trong ngày 2026-11-20 không ví OFAC/darklist nào chuyển USDC/USDT/WETH,
  nên điểm chỉ có ở seed. Thuật toán đã được chứng minh bằng test so với bản tham chiếu; cần thêm ngày có ví
  seed hoạt động, hoặc thêm ETH native (bảng `transactions`, 0,8 GB/ngày — vượt budget local).
- **Taint một chiều phủ thấp** (BAT-10: chỉ ~11 % node illicit trên Elliptic): đề xuất thêm điểm upstream exposure.
- **Ví sàn:** mới có OKX; Binance cần đọc API proof-of-reserves; Coinbase/Kraken chưa có nguồn công khai.
- **BAT-11 (scale, máy demo `ha`, ADR-0007 không cloud):** backfill 3–6 tháng, 50+ symbol, đo thời gian theo 2/4/6 executor, xử lý skew (ví sàn là node
  siêu lớn), compaction Iceberg. Nhờ config, phần code không phải đổi, chỉ tăng số executor và `data_budget`.
- **BAT-12 (tùy chọn):** tín hiệu tin tức GDELT cho lý do cảnh báo `NO_NEWS`.
