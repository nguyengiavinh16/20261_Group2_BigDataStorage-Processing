# R4: Batch, Lakehouse & Graph

> Dành cho: thành viên R4 và AI agent của họ. **Đọc `team/00-shared-context.md` trước.**
> Người dự phòng (backup): R5.

## 1. Sứ mệnh

Xây **lakehouse** (Bronze → Silver → Gold trên Iceberg) chứa phần "Volume" lớn nhất của dự án: lịch sử giao dịch Binance và giao dịch token trên Ethereum. Tạo **nhãn** (OFAC, darklist, vụ pump), **baseline** cho detector, **graph dòng tiền** và **điểm rủi ro ví**, cùng **báo cáo chất lượng dữ liệu** (O7). R4 là người cấp "tri thức lịch sử" cho hot path (qua Redis) và dữ liệu train/đánh giá cho R5.

## 2. Phạm vi

**Sở hữu:**
- `batch/**`: DAG, Spark job, DDL, graph
- `contracts/reference/*.csv`: symbol_map, token_registry, exchange_wallets
- `docs/source-notes.md` (tạo ở BAT-01)
- Đồng sở hữu `libs/common/.../features.py` (với R3) và `binance_vision.py`

**Phối hợp:**
- Contract `onchain_transfer.v1`, `label.v1`, `wallet_risk.v1` và các bảng trong `batch/ddl/`: đổi cần consumer (R3, R5) duyệt.
- Khóa Redis do R4 ghi (data-contracts §4).
- Collection Mongo `wallet_risk` do R4 export, R5 sở hữu index.

**Ngoài phạm vi:**
- Luồng real-time (R2, R3)
- Train model và dashboard (R5)
- Cài Airflow/Spark operator (R1). R4 viết DAG và job.

## 3. Môi trường theo giai đoạn

| Phase | Phạm vi dữ liệu (theo `data_budget`) |
|---|---|
| P0–P3 (kind) | binance.vision: ≤ 10 symbol × ≤ 7 ngày (quanh các vụ pump + vài ngày bình thường); AWS ETH `token_transfers`: **1 ngày**, chỉ token tracked; OFAC/darklist đầy đủ (nhỏ); Spark 1 executor 2 GB |
| P4 (GCP) | 50+ symbol × 3–6 tháng; ETH 3 tháng; executor trên node Spot; đo thời gian xử lý theo số executor (2/4/6) cho báo cáo scale |

Bronze trên MinIO, luôn truy cập qua S3 API (`cg_batch.spark_session`); ADR-0007: không dùng cloud.

## 4. Đầu vào (Inputs)

| Input | Nguồn | Ghi chú / bẫy |
|---|---|---|
| binance.vision `spot/daily/trades` (+ klines nếu cần) | `https://data.binance.vision` | Zip CSV **không header**, có `.CHECKSUM`; timestamp ms (cũ) hoặc **µs (spot 2025+)**; có ngày thiếu file |
| AWS Public Blockchain ETH | `s3://aws-public-blockchain/v1.0/eth/{token_transfers,transactions,...}/date=YYYY-MM-DD/` (`--no-sign-request`, region us-east-2) | Đọc **schema thật** trước khi dùng; `value` chưa chia decimals; token giả mạo tên |
| OFAC SDN | sanctionslistservice.ofac.treas.gov (XML/CSV) | Địa chỉ ví nằm trong feature "Digital Currency Address – <coin>"; danh sách đổi theo thời gian |
| Darklist | github.com/MyEtherWallet/ethereum-lists | Độ tin cậy thấp hơn OFAC, có trùng |
| Pump-and-dump dataset | github.com/SystemsLab-Sapienza/pump-and-dump-dataset | Ground truth quan trọng nhất. Cần kiểm tra coin còn dữ liệu trên Binance |
| Elliptic (P3) | Kaggle (tài khoản free) | Benchmark thuật toán graph (Bitcoin) |
| OpenSanctions, GDELT (P4, tùy chọn) | opensanctions.org, data.gdeltproject.org | |
| Bronze Kafka archive | R2 (ING-08) `bronze/kafka/<topic>/dt=.../` | canonical trades live, alerts, DLQ |
| Hạ tầng | R1: MinIO, Postgres, Spark operator, Airflow | Trước khi có: chạy Spark local mode trên host |

## 5. Đầu ra (Outputs) và tiêu chí chấp nhận

| Output | Contract | Consumer | Tiêu chí chấp nhận |
|---|---|---|---|
| Bronze | layout trong `batch/airflow/dags/README.md` | mọi người | File gốc nguyên vẹn; DAG **incremental** (không tải lại file trùng checksum), **idempotent**; tôn trọng `data_budget` |
| `cg.silver.trades` | DDL + `canonical_trade.v1` | R3 (parity), R5 | Không trùng `event_id`; chạy lại một ngày thì số dòng không đổi; timestamp đúng cả file ms lẫn µs (có test) |
| `cg.silver.minute_price`, `cg.silver.onchain_transfers` | DDL + `onchain_transfer.v1` | R4 graph, R3 | `amount` đã chia decimals; `amount_usd` tính bằng **as-of join** (giá phút gần nhất ≤ thời điểm block); token không có trong registry thì `amount=null` và được đếm |
| `cg.silver.labels` | `label.v1` | graph, R5 | Mỗi nguồn có `confidence`, `valid_from/valid_to`; `label_id` xác định; OFAC parse ra đủ địa chỉ ETH (đếm và ghi số lượng vào source-notes) |
| `cg.gold.pump_cases` | DDL | R5 (O6), R3 | Mỗi vụ có `has_trade_data` đã kiểm tra thật trên binance.vision; **≥ 5 vụ dùng được** cho đánh giá (mục tiêu, báo sớm nếu không đạt) |
| `cg.gold.symbol_features_1m` + `cg.gold.symbol_baseline` | `symbol_features_1m.v1`, DDL | R5 (train), R3 (baseline) | Dùng **chính hàm** `cryptoguard_common.features.window_features` (applyInPandas); parity test với R3; baseline export lên Redis đúng khóa `baseline:<symbol>:<exchange>:<hour>` mỗi ngày |
| `cg.gold.wallet_edges`, `cg.gold.wallet_risk` | `wallet_risk.v1`, DDL | R3 (Redis), R5 (Mongo/API) | Spark taint cho kết quả **khớp `cg_batch.graph.taint.propagate_taint`** trên graph test; ví OFAC có risk 1.0; ví sàn không lan truyền taint; export Redis (risk ≥ 0.1) và Mongo |
| `cg.gold.data_quality_daily` (O7) | DDL | R5 (hiển thị), báo cáo | Mỗi nguồn mỗi ngày: records in/valid, duplicates, schema errors, unknown symbols, gaps, late, DLQ, p95 ingest lag |
| `docs/source-notes.md` | n/a | cả nhóm | Mỗi nguồn: URL, cách tải, schema thật (in từ Spark), kích thước đo được, bẫy đã gặp |
| Bảng scale (P4) | n/a | báo cáo | Thời gian xử lý 1 tháng ETH với 2/4/6 executor, dung lượng từng tầng |

## 6. Task board

### P0: Khởi động
- [x] **BAT-01** Spike dữ liệu:
  - Tải 1 ngày trades của 1 symbol (kiểm tra ms/µs).
  - In schema `token_transfers` của 1 ngày từ AWS.
  - Parse OFAC lấy địa chỉ ETH.
  - Đọc pump dataset; cùng R3 và R5 lập danh sách vụ pump có dữ liệu Binance, lưu `contracts/reference/pump_events_candidates.csv` (nhỏ).
  - Viết `docs/source-notes.md`.
  - *Done khi:* có danh sách ≥ 5 vụ hoặc báo rủi ro cho cả nhóm.
  - *Kết quả (2026-11-23, branch `thai`):* 314/318 vụ Binance có dữ liệu ngày pump và đủ 7 ngày baseline; shortlist local gồm 8 vụ (< 1 MB) đã thêm vào `symbol_map.csv`, **chờ R3/R5 xác nhận**. File 2020 dùng ms, file 2026 dùng µs. OFAC có 127 địa chỉ EVM. **Rủi ro cần cả nhóm quyết:** mọi vụ pump đều trên cặp BTC nên `volume_z` hiện luôn là `None` khi replay (xem `docs/source-notes.md` §6).

### P1: Lakehouse cơ bản
- [x] **BAT-02** Spark + Iceberg (JDBC catalog) chạy được local mode trên host và bằng SparkApplication; job `apply_ddl` tạo toàn bộ bảng trong `batch/ddl/iceberg_tables.sql`. Kiểm chứng version jar (`spark_session.PACKAGES`).
  - *Kết quả (2026-11-23, branch `thai`):* `apply_ddl --smoke` tạo đủ 11 bảng và ghi, đọc, xóa một bảng tạm, chạy được cả trên host (Spark local mode, 53 s) lẫn bằng `batch/k8s/apply-ddl.sparkapplication.yaml` (30 s). Chạy lại không đổi gì. Bộ jar đã kiểm chứng: Spark 3.5.3, Iceberg 1.6.1, hadoop-aws 3.3.4 + aws-java-sdk-bundle 1.12.262, postgresql 42.7.3. Các jar này được đưa sẵn vào image và có test để giữ khớp với `PACKAGES`. Trên Windows không có winutils thì dùng `CG_SPARK__DRIVER_EXTRA_CLASSPATH` (xem `batch/README.md`).
- [x] **BAT-03** DAG `binance_vision_daily`: plan theo watchlist và ngày, tải lên Bronze, kiểm checksum, incremental.
  - *Kết quả (2026-11-23, branch `thai`):* chạy thật trên Airflow 2.10.5 (chart 1.16.0). Lượt theo lịch tải ETHUSDT ngày 2026-11-22 (14,7 MB). Shortlist 8 vụ pump gồm 64 file (0,94 MB) được upload ở lần 1; chạy lại lần 2 thì cả 64 đều `skipped`, không tải lại byte nào. Vượt `data_budget` mà không có `allow_over_budget` thì DAG từ chối chạy. Logic nằm trong `cg_batch.bronze` và có unit test. Bước Silver thuộc BAT-04.
  - *Cần R1 xử lý (INF-05/INF-10):* (1) image `minio/minio:RELEASE.2025-04-22…` đã bị gỡ khỏi Docker Hub và quay.io; local tạm dùng `cgr.dev/chainguard/minio:latest` (chỉ đổi image). (2) `up-local.sh` đang cài chart Airflow mới nhất (1.22.0, tức Airflow 3.2.2), không khớp với image 2.10.5, nên cần `--version 1.16.0`. (3) Nếu helm chạy với `--wait` thì phải đặt `migrateDatabaseJob/createUserJob.useHelmHooks=false`, nếu không sẽ kẹt mãi.

### P2: Silver, Gold, nhãn
- [x] **BAT-04** Job `bronze_to_silver_trades` (binance.vision + Bronze Kafka canonical), MERGE theo `event_id`, đếm chất lượng.
  - *Kết quả (2026-11-23, branch `thai`):* job chạy được trên host và dưới dạng SparkApplication do DAG `binance_vision_daily` submit (task `silver_trades`, cần `batch/k8s/airflow-spark-submit.rbac.yaml`). Vụ GTO-BTC (8 ngày): 5.132 trade vào `silver.trades`, chạy lại thì 0 dòng mới, không trùng `event_id`. Cặp BTC được quy sang USD bằng klines 1m `BTCUSDT` (Bronze `klines_1m`, khoảng 74 KB/ngày) nạp vào `silver.minute_price` ngay trong job này (phần `minute_price` từ klines của BAT-05 coi như xong); trade lưu trước khi có giá sẽ được điền `quote_qty_usd` ở lần chạy sau. Ngày pump có volume $164k so với $12k–72k ở các ngày baseline, nên rủi ro "`volume_z` luôn null" ở BAT-01 đã có lời giải phía batch; phía stream (R3) vẫn cần quyết. Đếm chất lượng theo ngày và nguồn (`records_in`, `records_valid`, `rejected` theo lý do, `usd_missing`) được ghi log; bảng `gold.data_quality_daily` thuộc BAT-14. Nhánh đọc Kafka archive (`canonical.trades.v1`, jsonl.gz, kiểm schema) đã có và có unit test, nhưng chưa chạy thật vì ING-08 chưa ghi dữ liệu.
- [x] **BAT-05** `minute_price` (từ klines: xong trong BAT-04), `gold.symbol_features_1m` (applyInPandas với hàm chung), `gold.symbol_baseline` + export Redis. Parity test với R3.
  - *Kết quả (2026-11-30):* `cg_batch.gold`, job `gold_symbol_features`, task `gold_features` trong `binance_vision_daily`; parity với `window_features` của detector có test. `airflow dags test` vụ GTO-BTC (8 ngày, không tải thêm file nào): 2.236 dòng `gold.symbol_features_1m` (ngày pump max `volume_z` 296), 48 key `baseline:GTO-BTC:<exchange>:<giờ>` lên Redis (TTL 3 ngày, as-of 2020-11-03).
- [x] **BAT-06** Labels: OFAC, darklist, pump dataset → `silver.labels`; `gold.pump_cases` (kèm kiểm tra `has_trade_data`).
  - *Kết quả (2026-11-30):* `cg_batch.labels`, job `labels`, DAG `labels_refresh`; valid_from/valid_to dựng lại từ toàn bộ snapshot Bronze. `airflow dags test`: snapshot OFAC SDN.XML 29,7 MB, darklist 98 KB, pump CSV 37 KB vào Bronze (chạy lại thì `skipped`); `silver.labels` 1.666 dòng (OFAC 127 ví EVM `sanctioned`, darklist 652 `scam`/`phishing`, pump 887), `gold.pump_cases` 318 vụ (314 `has_trade_data`). Sửa kèm: tải HTTPS dùng CA bundle `certifi` (kho CA Debian của image thiếu root Sectigo R46 mà OFAC dùng), vẫn kiểm chứng chỉ đầy đủ.

### P3: On-chain và graph
- [x] **BAT-07** DAG + job AWS ETH `token_transfers` (lọc token tracked) → `silver.onchain_transfers` (decimals, USD as-of).
  - *Kết quả (2026-11-30):* `cg_batch.onchain`, job `onchain_transfers`, DAG `aws_eth_transfers_daily` chạy tay, budget 1 ngày. Ngày 2026-11-20: Spark đọc thẳng bucket AWS ẩn danh (351,8 MB), Bronze giữ token tracked = 172 MB; `silver.onchain_transfers` 1.674.615 dòng (USDC 683k, USDT 706k, WETH 285k), 0 reject, 0 thiếu USD (WETH theo giá ETHUSDT 1m). Lần đầu executor 1g bị OOM: `spark_k8s` cố định 1g, nay lấy từ config `spark.*` (local: executor 2g).
- [x] **BAT-08** `gold.wallet_edges` (gộp theo src, dst, token).
  - *Kết quả (2026-11-30):* `spark_graph.wallet_edges` = `risk.aggregate_edges`, overwrite partition `as_of_date`. Ngày 2026-11-20: 771.970 cạnh, 464.214 ví.
- [x] **BAT-09** Taint (Pregel hoặc join lặp, khớp bản reference), hops, PageRank (GraphFrames hoặc join lặp), fan-in/out → `gold.wallet_risk`; export Redis và Mongo. Ghi công thức risk vào `batch/README.md`.
  - *Tiến độ (2026-11-30):* code + test xong; dùng join lặp thay GraphFrames (không cần jar thêm). Test Spark so khớp reference trên cùng một đồ thị (taint, hops, nearest seed, PageRank, fan-in/out, risk). Công thức v1.1 trong `batch/README.md`. Chạy thật 2026-11-20: `gold.wallet_risk` 464.214 ví; export Redis 629 `wallet_risk:*` (TTL 3 ngày) + 263 `exchange_wallet:*`, Mongo 629 document. Tiêu chí chấp nhận đạt: Spark khớp reference trên graph test, ví OFAC risk 1.0 (seed = độ tin cậy nhãn), ví sàn không lan taint, export Redis (≥ 0,1) và Mongo. Lưu ý: ngày 2026-11-20 không ví seed nào (OFAC/darklist) giao dịch USDC/USDT/WETH nên taint chưa lan trên dữ liệu thật (max hops 0); cần thêm một ngày có ví seed hoạt động (vượt budget 1 ngày) để minh họa.
- [x] **BAT-10** Kiểm chứng thuật toán graph trên Elliptic (so với baseline đơn giản, báo AUC/precision).
  - *Kết quả (2026-11-30):* `cg_batch.graph.elliptic` trên bản Kaggle (46.564 giao dịch có nhãn, 4.545 illicit, 234.355 cạnh; lộ 30 % làm seed, 5 lần lặp). Cấu hình production (xuôi dòng tiền, 3 hop): taint AUC 0,549 / precision@k 0,187, hơn random (0,501 / 0,143) và degree (0,380 / 0,036), nhưng chỉ chạm 10,9 % node illicit bị ẩn. Coi cạnh hai chiều: AUC 0,788 (3 hop) và 0,838 (6 hop), precision@k ≈ 0,60. Đề xuất v1.2 (cần R3/R5 duyệt): thêm điểm upstream exposure riêng. Bảng đầy đủ trong `batch/README.md` và `batch/TECHNOLOGY.md`.
- [x] **BAT-13** Lập `exchange_wallets.csv` (mỗi dòng có nguồn công khai `source_url`) + export Redis `exchange_wallet:*`.
  - *Kết quả (2026-11-30):* 263 ví OKX (DefiLlama adapter, commit pin) qua `cg_batch.tools.exchange_wallets`; export 263 key `exchange_wallet:*` lên Redis (đã kiểm trên cluster). Binance (API PoR) chưa thêm, chưa có nguồn cho Coinbase/Kraken (`docs/source-notes.md` §7).
- [x] **BAT-14** `gold.data_quality_daily` từ Bronze DLQ + Silver counts (+ metric stream từ ING-09) → O7.
  - *Kết quả (2026-11-30):* `cg_batch.quality`, job `data_quality`, DAG `data_quality_daily`; đếm lại từ Bronze bằng cùng parser của Silver, MERGE theo (dt, source). `airflow dags test` cho 2020-11-02/03 (GTO-BTC): 4 dòng (`binance_vision` 416 / 2.296 trade, `binance_vision_klines_1m` 1.440 phút), 0 lỗi, 0 gap, khớp số của BAT-04. Phần DLQ và nguồn `live` có code + test nhưng chưa có dữ liệu thật (chờ ING-08/09); onchain chạy khi có BAT-07.

### Nâng cao (thêm 2026-12-04, theo `levelupproject.txt`; giải thích từng cách xử lý: `batch/STREAMING.md`)
- [x] **BAT-15** Streaming lakehouse: Kafka `canonical.trades.v1` → `silver.trades`, `gold.symbol_features_1m` trong khoảng 1 phút; quarantine, giao dịch trễ, chống trùng, chịu lỗi (ADR-0008, Proposed).
  - *Kết quả (2026-12-04):* chạy trên kind với Kafka thật. 24.761 dòng không mất không trùng sau khi giết driver giữa batch; phát lại 5.132 giao dịch GTO thật thì chèn 0 dòng. **Chưa có dữ liệu live thật** (chờ ING-06).
- [x] **BAT-16** Cổng Write–Audit–Publish cho `silver.trades` bằng nhánh Iceberg.
  - *Kết quả (2026-12-04):* `airflow dags test` vụ GTO-BTC đạt và công bố; ép ngưỡng thì job fail và `main` giữ nguyên.
- [x] **BAT-17** `data_quality_daily` chạy theo Airflow Dataset; DAG `lakehouse_maintenance`.
  - *Kết quả (2026-12-04):* Dataset kích hoạt đúng 8 ngày vừa nạp; bảo trì dry-run 13 bảng, chạy thật trên 2 bảng Gold. Chưa xóa snapshot cũ trên cụm.
- *Cần báo nhóm:* R1: `up-local.sh` cài Strimzi `latest` (1.x) chỉ còn API `v1`, trong khi manifest dùng `v1beta2`; cần pin 0.51.0 (đã kiểm) hoặc đổi manifest. *Đã xong (2026-12-17):* R1 pin Strimzi 1.3.1 trong `infra/versions.env` trên `main`; số đo của R4 trước đó chạy 0.51.0. R2/R3: duyệt ADR-0008 và thêm `batch/stream_trades (R4)` vào `consumers` của `canonical.trades.v1`. R5: hai bảng mới `silver.trades_quarantine`, `gold.stream_quality_1m`.
- *Ghi chú (2026-12-08), dữ liệu thật:* đã nạp trọn ngày 2026-12-07 BTC + ETH (7.589.910 trade, qua cổng audit, chạy lại 0 dòng mới) và chạy luồng live Binance → Silver/Gold (≈ 4.300 trade/phút, ≤ ~70 s). Sửa OOM của `gold_symbol_features`: nhóm pandas theo khối 10 cửa sổ. Kết quả: `batch/STREAMING.md` §8b.
- *Cần báo nhóm (2026-12-08):* R2: `cg_batch.tools.live_bridge` là cầu nối tạm raw → canonical, gọi nguyên `normalize_envelope` của R2; tắt khi ING-06 chạy. Collector Binance của R2 đã chạy live trên host 30 phút (một kết nối, không reconnect, không lỗi, 202.449 tin, 0 vào DLQ), là bằng chứng cho tiêu chí "needs live run" của ING-03 nhưng chưa đủ 1 giờ.
- *Ghi chú (2026-12-15), giám sát luồng:* exporter `cg_batch.tools.flow_exporter` (Deployment `cg-flow-exporter`, ServiceMonitor) + metrics Spark streaming của `cg-stream-trades` (PodMonitor) + dashboard Grafana "CryptoGuard · Luồng dữ liệu (R4)" trong `batch/k8s/monitoring/`; cách dùng ở `batch/STREAMING.md`.
- *Cần báo nhóm (2026-12-15):* R1: đã cài kube-prometheus-stack bằng `make up-monitoring` (values của R1, không sửa) trên cụm local. Dashboard R4 là ConfigMap `cg-flows-dashboard` trong `cg-monitoring` (sidecar Grafana tự nạp); khi làm INF-12 có thể chuyển JSON vào `infra/grafana/`. Để có consumer lag và metrics broker, INF-08 nên bật Strimzi `kafkaExporter` + `metricsConfig`; R4 hiện chỉ đọc offset topic.
- *Ghi chú (2026-12-15), thêm 3 luồng live:* job streaming chạy thêm query `onchain` (`canonical.onchain_transfers.v1` → `silver.onchain_transfers`) và `orderbook` (`raw.depth.binance.v1` → bảng mới `silver.orderbook_snapshots`) trong cùng driver; trade 4 sàn đi qua query `trades` sẵn có. Chạy thật 10 phút bằng code R2 (worktree `vinh_final`): 192.728 trade (4 sàn), 12.791 transfer, 1.198 snapshot, 0 quarantine. Chi tiết ở `batch/STREAMING.md` §8c.
- *Cần báo nhóm (2026-12-15), 3 luồng live:* R2: merge `vinh_final` vào `main` (collector Coinbase/Kraken/ETH/depth + normalizer on-chain đã chạy tốt với R4); thêm `batch/stream_trades (R4)` vào `consumers` của `canonical.onchain_transfers.v1` và `raw.depth.binance.v1`; bộ dò gap cảnh báo nhầm với depth (`lastUpdateId` vốn nhảy), OKX, Kraken; collector không flush producer khi hết `--duration-seconds`; collector OKX đẩy chữ `pong` (trả lời heartbeat) vào `raw.trades.okx.v1` như dữ liệu, 29 tin vào DLQ trong 10 phút; `exchanges.enabled` trong config mới có binance + okx. R3: `silver.orderbook_snapshots` (best bid/ask, spread, imbalance 5/20, mảng 20 mức) sẵn cho DET-12 spoofing. R5: bảng mới `silver.orderbook_snapshots`; `silver.onchain_transfers` nay có dòng `pending` / `retracted` từ luồng live (job AWS ghi đè thành `confirmed`).

### P4: Scale (cloud)
- [ ] **BAT-11** Backfill trên GCP (3–6 tháng, 50+ symbol, 3 tháng ETH); tối ưu partition, skew (ví sàn là node siêu lớn), compaction Iceberg; đo bảng scale.
  - *Ghi chú (2026-11-30):* không làm ở pha local (cần GCP).
  - *Ghi chú (2026-12-17):* ADR-0007 bỏ cloud; BAT-11 chuyển sang máy demo bố cục `ha`, quy mô theo RAM/đĩa của máy đó.
- [ ] **BAT-12** (Tùy chọn) GDELT 15 phút → tín hiệu "có tin tức" theo asset cho reason `NO_NEWS`.
  - *Ghi chú (2026-11-30):* tùy chọn, bỏ qua ở pha này.

## 7. Quy tắc kỹ thuật riêng

- **Không đụng file trong Bronze sau khi đã ghi** (bất biến). Sửa lỗi bằng cách chạy lại Silver/Gold.
- Mọi job nhận tham số ngày, **idempotent** (MERGE hoặc overwrite partition), ghi log số dòng in/out/rejected.
- Công việc nặng chạy trong Spark, không chạy trong Airflow worker.
- Feature batch **phải** gọi hàm chung. Không viết lại công thức bằng Spark SQL.
- Nhãn có thời hạn: khi đánh giá ở thời điểm T, chỉ dùng nhãn có `valid_from ≤ T < valid_to`, tránh rò rỉ tương lai.
- Mỗi dòng `exchange_wallets.csv` phải có nguồn công khai. Không đoán địa chỉ.
- Local tuân `data_budget`; download mặc định không được vượt budget.

## 8. Metrics và log

Mỗi job log JSON: `job`, `date`, `rows_in`, `rows_out`, `rows_rejected`, `duration_s`. Các con số này được tổng hợp vào `gold.data_quality_daily`. Airflow SLA/alert khi DAG fail (P4).

## 9. Kiểm thử bắt buộc

- Unit: taint/hops reference (đã có), parser binance.vision (ms/µs), parser OFAC (fixture XML nhỏ tự tạo), decode decimals, as-of join (pandas nhỏ).
- Parity: `window_features` batch so với stream (với R3).
- Idempotency: chạy job 2 lần trên cùng ngày cho số dòng bằng nhau (integration).

## 10. Cần tìm hiểu

Spark DataFrame, partitioning, skew, applyInPandas/mapInPandas; Iceberg (MERGE, partition transforms, time travel, compaction); Airflow (TaskFlow, dynamic task mapping, backfill, KubernetesPodOperator/SparkKubernetesOperator); GraphFrames (PageRank, Pregel/aggregateMessages); ERC-20 (Transfer event, decimals); taint analysis/AML; S3 API.

## 11. Giao tiếp với các vai trò khác

| Khi nào | Với ai | Nội dung |
|---|---|---|
| BAT-01 | R3, R5 | Danh sách vụ pump đánh giá được, kích thước dữ liệu thực tế |
| BAT-02 | R5 | Cách đọc Gold (Spark hoặc Trino), tên bảng |
| BAT-05 | R3 | Baseline trong Redis sẵn sàng, ngày cập nhật |
| BAT-06 | R5 | `gold.pump_cases` cho evaluation |
| BAT-09 | R3, R5 | `wallet_risk` trong Redis và Mongo, công thức risk |
| BAT-14 | R2, R5 | Định nghĩa từng cột data quality |
| Symbol mới | R2 | Cập nhật `symbol_map.csv` |

## 12. Rủi ro và câu hỏi mở

- Ít vụ pump còn dữ liệu Binance: báo ở P0; bổ sung bằng nhãn bán tự động (rule mạnh + kiểm tra tay), ghi rõ hạn chế.
- Graph quá lớn: giới hạn token, khoảng thời gian, k bước, cắt ở ví sàn.
- ~~Iceberg trên GCS (P4)~~: bỏ theo ADR-0007 (không cloud).

## 13. Prompt mẫu cho AI agent

> Tôi là R4 (Batch, Lakehouse & Graph) của CryptoGuard. Đọc `AGENTS.md`, `team/00-shared-context.md`, `team/04-batch-lakehouse-graph.md`, `batch/ddl/iceberg_tables.sql`, `batch/src/cg_batch/spark_session.py` và `libs/common/src/cryptoguard_common/binance_vision.py`. Làm task **BAT-04**: job `bronze_to_silver_trades` theo docstring, dùng `trade_row_to_canonical` qua mapInPandas, MERGE vào `cg.silver.trades` theo `event_id`, tham số `--date`, log số dòng. Chỉ sửa trong `batch/`. Viết unit test cho phần thuần Python và hướng dẫn chạy bằng Spark local mode trên host trỏ vào MinIO `localhost:30900`.
