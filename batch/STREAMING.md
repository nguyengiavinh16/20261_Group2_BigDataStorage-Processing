# Luồng xử lý nâng cao của R4: streaming lakehouse, cổng chất lượng, bảo trì (BAT-15 → BAT-17)

> Trả lời ba ý của `levelupproject.txt`: (1) luồng xử lý phức tạp hơn, (2) nêu rõ **từng** cách xử lý,
> (3) thêm công nghệ để giải quyết vấn đề. Phần batch có sẵn: [TECHNOLOGY.md](TECHNOLOGY.md).
> Quyết định công nghệ: [ADR-0008](../docs/decisions/ADR-0008-streaming-lakehouse.md).

## 1. Trước và sau

| | Trước (BAT-01…14) | Sau |
|---|---|---|
| Dữ liệu live vào Silver | Chờ archiver của R2 ghi file, rồi batch chạy theo ngày | Dưới khoảng 1 phút sau khi vào Kafka |
| Giao dịch đến trễ | Lần chạy batch sau mới có | Cửa sổ phút tương ứng được tính lại ngay |
| Bản ghi hỏng của luồng live | Chỉ đếm trong báo cáo ngày | Giữ nguyên văn và vị trí Kafka trong bảng quarantine |
| Dữ liệu xấu từ batch | Vào thẳng bảng chính | Phải qua kiểm tra trên nhánh riêng mới được công bố |
| Báo cáo chất lượng | Chạy theo giờ cố định | Chạy thêm ngay khi có dữ liệu mới, đúng những ngày vừa nạp |
| File nhỏ, snapshot cũ | Tích tụ mãi | DAG gộp file và dọn hằng ngày |

## 2. Sơ đồ

```
                         Kafka canonical.trades.v1 (R2 ghi)
                    ┌───────────────┴────────────────┐      mỗi query có offset + checkpoint riêng
                    ▼                                ▼
     query `trades` (foreachBatch, 60 s)     query `stream_quality` (watermark + RocksDB)
     1 parse + kiểm schema ─▶ silver.trades_quarantine      1 parse + kiểm schema
     2 điền USD (join silver.minute_price)                  2 watermark 30 s theo event_ts
     3 MERGE silver.trades theo event_id                    3 đếm theo phút, sàn, symbol
     4 tính lại các cửa sổ bị chạm ─▶ gold.symbol_features_1m   ─▶ gold.stream_quality_1m

 Airflow: binance_vision_daily
   Bronze ─▶ MERGE vào NHÁNH audit_x của silver.trades ─▶ kiểm ─┬─ đạt: MERGE cùng các dòng vào main ─▶ gold_features
                                                               │         └▶ Dataset cg://silver/trades ─▶ data_quality_daily
                                                               └─ không đạt: job fail, main giữ nguyên, nhánh còn 7 ngày để xem
 Airflow: lakehouse_maintenance (hằng ngày): gộp file nhỏ ─▶ xóa snapshot cũ ─▶ xóa file mồ côi
```

Chia việc với Flink (R3): Flink tính cảnh báo trong vài giây và **bỏ** sự kiện quá trễ. Job này ghi **lịch sử đầy
đủ**: chậm hơn (khoảng 1 phút) nhưng không bỏ giao dịch trễ. Cả hai gọi chung `window_features`.

## 3. Từng cách xử lý trong job streaming (BAT-15)

Code: [`jobs/stream_trades.py`](src/cg_batch/jobs/stream_trades.py), logic thuần: [`stream.py`](src/cg_batch/stream.py).

| # | Vấn đề | Cách xử lý | Vì sao chọn cách này |
|---|---|---|---|
| 1 | **Tin nhắn hỏng** (JSON vỡ, sai schema, `NaN`, tin rỗng) | Kiểm bằng chính JSON Schema của nhóm; bản hỏng vào `silver.trades_quarantine` kèm topic, partition, offset và nguyên văn. Luồng vẫn chạy tiếp | Một tin hỏng không được làm dừng cả luồng, và phải truy lại được. `NaN` phải chặn riêng vì nó lọt qua điều kiện `price > 0` của schema |
| 2 | **Thời gian ở tương lai** | `event_ts` lớn hơn giờ broker quá 60 s thì vào quarantine với lý do `FUTURE_EVENT` | Một sự kiện ghi năm 2099 sẽ đẩy watermark lên năm 2099, và Spark coi mọi giao dịch thật sau đó là "quá trễ" |
| 3 | **Bản ghi trùng** (Kafka giao ít nhất một lần, producer gửi lại) | Khử trong micro-batch theo `event_id`, rồi `MERGE INTO silver.trades ON event_id` | Chính bảng Silver là bộ nhớ khử trùng, nên bắt được cả bản trùng cách nhau nhiều ngày. Nếu khử bằng state của Spark thì chỉ nhớ được trong khoảng watermark |
| 4 | **Job chết giữa chừng** | Checkpoint lưu offset trên S3 (MinIO); Spark chạy lại đúng micro-batch dở. Mọi lệnh ghi của query `trades` đều là MERGE nên chạy lại không đổi kết quả. Spark Operator tự khởi động lại (`OnFailure`) | "Giao ít nhất một lần" + "ghi idempotent" = kết quả đúng một lần, không cần transaction xuyên hệ thống |
| 5 | **Giao dịch đến trễ** | Sau MERGE, mọi cửa sổ 1 phút mà micro-batch chạm tới được **tính lại từ toàn bộ Silver**, rồi MERGE vào Gold | Trễ bao lâu cũng sửa đúng cửa sổ của nó. Với Binance, cửa sổ liền kề cũng được tính lại vì `is_complete` của nó có thể đổi (dòng 14) |
| 6 | **Đến sai thứ tự** | Không phụ thuộc thứ tự: cửa sổ theo `event_ts`, hàm feature tự sắp xếp | Có test đưa cùng dữ liệu theo ba thứ tự khác nhau, kết quả bằng batch |
| 7 | **Quy đổi USD** cho cặp không phải USD | Join luồng với bảng `silver.minute_price`, đọc lại ở mỗi micro-batch. Chưa có giá thì để `null`; job batch điền sau | Không chặn luồng để chờ giá |
| 8 | **`volume_z`** | Lấy baseline của đúng ngày từ `gold.symbol_baseline`, gọi `volume_zscore` dùng chung | Không viết lại công thức, nên stream và batch ra cùng một số |
| 9 | **Sức khỏe luồng theo phút** | Query riêng có **watermark** 30 s: đếm bản ghi, bản trùng, mã giao dịch Binance bị hụt, độ trễ p95/max. Mỗi phút ghi đúng một lần khi watermark đóng phút đó | Đây là chỗ cần state thật. Nhóm (phút, sàn, symbol) đến sau watermark bị bỏ và được đếm (`late_groups_dropped`) |
| 10 | **State lớn dần** | State nằm trong **RocksDB** (trên đĩa, ngoài heap JVM), tự xóa khi watermark đi qua; 4 partition thay vì 200 mặc định | Executor local chỉ có 1 GB; 200 state store nghĩa là 200 file checkpoint mỗi phút |
| 11 | **Dồn ứ sau khi nghỉ** | `maxOffsetsPerTrigger` = 50.000 | Bật lại sau một ngày nghỉ thì xử lý từng phần, không nuốt hết một lần rồi hết RAM |
| 12 | **Hai query hỏng độc lập** | Một query chết thì cả ứng dụng thoát, operator khởi động lại cả hai từ checkpoint riêng | Tránh tình trạng "nửa sống" mà không ai biết |
| 13 | **Phút đang chạy dở** | Dòng Gold của phút hiện tại là tạm: `window_end_ts_us > computed_at_ts_us` | Người đọc tự lọc được, không cần thêm cột |
| 14 | **Phút bị thiếu dữ liệu** (tắt máy, mất kết nối) | Mã giao dịch Binance tăng liên tục, nên mã bị nhảy là mất dữ liệu. Phút trước và phút sau chỗ nhảy có `is_complete = false`, cả dòng sàn lẫn dòng `ALL`. Nạp lại ngày đó từ binance.vision rồi chạy Gold thì trở về `true` | R5 loại được phút thiếu khi train. Chưa kiểm được OKX, Coinbase, Kraken; phút live đầu tiên của một cặp, và phút cuối trước khi dừng (tới khi có giao dịch mới), vẫn là `true` |
| 15 | **Phân biệt live và lịch sử trong Gold** | Cột `source` của `gold.symbol_features_1m`: `binance_vision` nếu phút đó có giao dịch lấy từ file công bố, còn lại là `live`. Bảng tạo trước khi có cột này: chạy lại `apply_ddl` trước khi chạy job mới; dòng cũ là `null` tới khi chạy lại Gold cho ngày đó | R5 lọc hoặc đặt trọng số khi train. Cột chỉ có ở Gold, không thuộc contract `symbol_features_1m.v1`, nên bỏ nó trước khi kiểm schema |

Hai chế độ, cùng code và cùng checkpoint (**không** chạy hai bản cùng lúc): chạy liên tục trên cụm, hoặc
`--available-now` để xử lý hết phần đang có trong Kafka rồi dừng (hợp với máy yếu).

## 4. Cổng chất lượng Write–Audit–Publish (BAT-16)

Code: [`audit.py`](src/cg_batch/audit.py) và `bronze_to_silver_trades.py`. Ngưỡng: `quality_gate` trong `config/base.yaml`.

1. **Write:** tạo nhánh Iceberg `audit_<hash của ngày + symbol>` từ `main`, MERGE vào nhánh. Người đọc bảng chưa thấy gì.
2. **Audit** trên chính dữ liệu đã ghi, chỉ những ngày vừa nạp:

| Kiểm tra | Chặn khi |
|---|---|
| Trùng `event_id` | có bất kỳ dòng nào |
| `price`/`qty` null, ≤ 0, NaN, vô cực | có bất kỳ dòng nào |
| Mất dữ liệu | nhánh có ít dòng hơn `main` |
| Tỷ lệ bản ghi bị loại | > 1 % |
| Tỷ lệ thiếu giá USD | > 5 % (thiếu USD thì `volume_z` luôn null và rule pump không bao giờ bắn, lỗi từng gặp ở BAT-01) |

3. **Publish:** đạt thì MERGE chính các dòng vừa kiểm vào `main` (theo `event_id`, idempotent) rồi xóa nhánh.
   Không đạt thì job fail, `gold_features` không chạy, và nhánh được giữ 7 ngày để điều tra:
   `SELECT * FROM cg.silver.trades.branch_audit_<hash>`.

**Hai bên cùng ghi.** Job streaming commit vào `main` mỗi phút, nên `main` gần như không bao giờ còn là tổ tiên của
nhánh và `fast_forward` sẽ luôn bị từ chối ("main is not an ancestor"). Vì vậy bước công bố là một MERGE vào `main`
thay vì đổi con trỏ: tốn thêm một lần ghi, nhưng chạy được song song với stream và không bên nào đè dữ liệu của bên kia.

## 5. Điều phối theo dữ liệu và bảo trì (BAT-17)

- **Airflow Dataset:** task `silver_trades` chạy xong thì cập nhật Dataset `cg://silver/trades` kèm danh sách ngày đã
  công bố. `data_quality_daily` có lịch `DatasetOrTimeSchedule`: vẫn chạy hằng ngày, và chạy thêm khi Dataset đổi, đúng
  những ngày đó. Nạp bù năm 2020 thì báo cáo của năm 2020 được tính, không phải của hôm nay.
- **DAG `lakehouse_maintenance`** (03:00 UTC, job [`maintenance.py`](src/cg_batch/jobs/maintenance.py)). Streaming commit
  mỗi phút nên sinh snapshot liên tục, và bảng chỉ ghi nối (`stream_quality_1m`) sinh mỗi phút ít nhất một file nhỏ.
  Với từng bảng:

| Bước | Tác dụng | An toàn vì |
|---|---|---|
| `rewrite_data_files` | Gộp file nhỏ, đọc nhanh hơn | Không đổi dòng nào; nhóm file đụng MERGE đang chạy thì bỏ qua (`partial-progress`) |
| `expire_snapshots` | Bỏ lịch sử quá 7 ngày (giữ ít nhất 5) và nhánh audit hết hạn | Dữ liệu hiện tại luôn được giữ |
| `remove_orphan_files` | Xóa file không snapshot nào dùng (do job bị giết) | Chỉ xóa file cũ hơn 3 ngày; xem trước bằng `--dry-run` |
| Giới hạn số file metadata | Thư mục `metadata/` không phình | Thuộc tính bảng của Iceberg |

## 6. Công nghệ thêm vào

| Công nghệ | Giải quyết | Chi phí |
|---|---|---|
| **Spark Structured Streaming 3.5.3** | Đưa Kafka vào Iceberg bằng đúng engine, image và hàm đã có | Không thêm dịch vụ |
| **Kafka connector** `spark-sql-kafka-0-10` | Đọc topic, quản lý offset | 4 jar, 5,7 MB trong image `cg-batch` |
| **RocksDB state store** | State ngoài heap | Có sẵn trong Spark, 1 dòng cấu hình |
| **Iceberg branch + MERGE vào `main`** | Write–Audit–Publish | Có sẵn trong Iceberg 1.6.1; `fast_forward` không dùng được khi stream đang ghi |
| **Iceberg maintenance procedures** | File nhỏ, snapshot, file mồ côi | Có sẵn |
| **Airflow Dataset** | Chạy theo dữ liệu thay vì theo giờ | Có sẵn trong Airflow 2.10 |

Không thêm Debezium, dbt, Great Expectations hay Schema Registry: các việc trên đã giải quyết được bằng thứ đang có.

## 7. Chạy thử

```bash
make image-batch image-airflow
kubectl -n cg-batch delete sparkapplication cg-apply-ddl --ignore-not-found
kubectl apply -f batch/k8s/apply-ddl.sparkapplication.yaml            # tạo 2 bảng mới
kubectl apply -f batch/k8s/stream-trades.sparkapplication.yaml        # job chạy liên tục
PYTHONPATH=batch/src python -m cg_batch.tools.stream_demo --late-after 150   # dữ liệu giả có lỗi + số kỳ vọng
kubectl -n cg-batch logs cg-stream-trades-driver | grep -E 'micro-batch merged|stream progress'
kubectl -n cg-batch delete sparkapplication cg-stream-trades          # dừng; checkpoint giữ vị trí
```

Dữ liệu demo dùng symbol không có thật `CGDEMO-USDT` nên không lẫn với giao dịch thật.

Checkpoint nằm ở `s3a://cg-lake/warehouse/_checkpoints/stream_lakehouse/<query>` vì policy MinIO `cg-batch` của R1 chỉ
cho ghi `bronze/`, `warehouse/`, `tmp/` (trước 17/12 là `checkpoints/stream_lakehouse`, ngoài policy nên job bị từ chối
ghi). Cụm đã chạy với đường dẫn cũ thì chép checkpoint sang trước lần chạy đầu, khi job đang dừng
(`mc mirror <alias>/cg-lake/checkpoints/stream_lakehouse <alias>/cg-lake/warehouse/_checkpoints/stream_lakehouse`).
Nếu không chép, job đọc lại Kafka từ `earliest` (giữ 72 giờ): Silver không trùng nhờ MERGE theo `event_id`, nhưng
`gold.stream_quality_1m` là bảng append nên các phút còn trong Kafka sẽ có thêm một dòng.

### Xem luồng nào đang chạy: Prometheus + Grafana

```bash
make up-monitoring                                   # kube-prometheus-stack (values của R1), Grafana :30300
make image-airflow                                   # cg-airflow:dev có thêm confluent-kafka cho exporter
kubectl apply -f batch/k8s/monitoring/flow-exporter.yaml
kubectl -n cg-monitoring create configmap cg-flows-dashboard \
  --from-file=batch/k8s/monitoring/cg-flows.dashboard.json --dry-run=client -o yaml | kubectl apply -f -
kubectl -n cg-monitoring label configmap cg-flows-dashboard grafana_dashboard=1 --overwrite
```

Mở http://localhost:30300, dashboard **CryptoGuard · Luồng dữ liệu (R4)** (tài khoản admin nằm trong
`infra/helm-values/kube-prometheus-stack.local.yaml`). Dashboard tự làm mới mỗi 10 giây và có:

- 6 ô số: tin/giây vào topic raw và canonical, tin/giây vào DLQ (đỏ khi khác 0), số dòng `silver.trades`, số job Spark
  đang chạy, số nguồn exporter đọc được (đủ là 4).
- **Luồng nào đang chạy**: mỗi topic, job Spark và bảng là một hàng; xanh khi topic có tin mới trong 1 phút, job ở
  trạng thái RUNNING, hoặc bảng có commit trong 3 phút.
- Biểu đồ tin/giây theo topic, dòng/phút vào từng bảng, tốc độ vào và xử lý của Spark Structured Streaming, thời gian
  một micro-batch.
- Bảng chi tiết: các bảng Iceberg (số dòng, ghi lần cuối cách đây, dòng thêm, snapshot), lần chạy gần nhất của từng DAG,
  các SparkApplication.

Nguồn số liệu:

| Metric | Đến từ |
|---|---|
| `cg_kafka_topic_messages_total{topic}` | [`tools/flow_exporter.py`](src/cg_batch/tools/flow_exporter.py): high watermark của topic |
| `cg_spark_application_info{app,spark_job,state}` | exporter: SparkApplication trong `cg-batch` (Kubernetes API) |
| `cg_airflow_dag_last_run{dag_id,state}`, `..._end_timestamp_seconds`, `cg_airflow_dag_paused` | exporter: Postgres `airflow` |
| `cg_iceberg_table_rows`, `..._last_commit_timestamp_seconds`, `..._last_commit_added_rows`, `..._snapshots` | exporter: catalog JDBC + metadata JSON trên MinIO |
| `cg_flow_source_up{source}` | exporter: 0 khi không đọc được nguồn đó, các nguồn khác vẫn xuất |
| `metrics_cg_stream_trades_driver_spark_streaming_*` | PrometheusServlet của driver `cg-stream-trades` (sparkConf trong manifest), PodMonitor |

Exporter chạy trong cụm (Deployment `cg-flow-exporter`, image `cg-airflow:dev`, quyền chỉ đọc SparkApplication) và
Prometheus lấy số liệu qua PodMonitor `cg-components` của R1 (nhãn `part-of: cryptoguard`, cổng tên `metrics`) mỗi 15 giây, nên R4 không tạo Service hay ServiceMonitor riêng. Collector và `live_bridge` chạy trên host nên dashboard thấy chúng
qua topic mà chúng ghi vào. Prometheus + Grafana tốn thêm khoảng 1 GB RAM; trên máy 7,6 GB nên tạm scale `cg-mongo` và
`airflow-webserver` về 0 khi xem.

## 8. Kết quả kiểm chứng (2026-12-04, cụm kind, Kafka 4.x qua Strimzi 0.51.0, 1 executor 1 GB)

| Kịch bản | Kỳ vọng | Đo được |
|---|---|---|
| 5.007 tin nhắn có lỗi cài sẵn | 4.954 dòng Silver, 50 trùng, 3 hỏng | Đúng cả ba số; micro-batch lớn nhất mất 13,3 s |
| 10 giao dịch trễ khoảng 7 phút, gửi sau 150 s | Vẫn vào Silver, sửa 1 cửa sổ | 10 dòng, 1 cửa sổ được tính lại |
| Xóa pod driver giữa micro-batch 20.010 tin | Không mất, không trùng | Operator dựng lại, batch chạy lại sau khoảng 30 s; tổng 24.761 dòng = 24.761 `event_id`, tổng USD khớp 6 chữ số thập phân |
| Phát lại 5.132 giao dịch GTO-BTC thật mà batch đã nạp | 0 dòng mới, Gold không đổi | Chèn 0, tính lại 1.118 cửa sổ, tổng `volume_z` giữ nguyên; query sức khỏe bỏ 1.118 nhóm quá trễ |
| Dừng job, bật lại sau | Chạy tiếp, không đọc lại từ đầu | Tiếp tục từ batch 5 |
| `binance_vision_daily` qua nhánh audit (8 ngày GTO) | Đạt, công bố, Gold chạy tiếp | 0 lỗi; 2.236 cửa sổ, 48 baseline như trước |
| Ép ngưỡng để cổng phải chặn | `main` giữ nguyên, nhánh còn lại | Thoát mã 1, `main` không đổi, nhánh giữ 7 ngày |
| Dataset kích hoạt `data_quality_daily` | Đúng 8 ngày năm 2020 | Run `dataset_triggered__…` thành công với 8 ngày |
| `lakehouse_maintenance` | Dữ liệu không đổi | Dry-run 13 bảng, 0 file mồ côi; chạy thật trên 2 bảng Gold, số dòng giữ nguyên |

Test tự động (`batch/tests/test_stream.py`, `test_audit.py`): chạy cả micro-batch trên catalog Iceberg trong bộ nhớ, gồm
chạy lại cùng batch, giao dịch trễ, so khớp stream với batch, nhánh audit, công bố khi stream vừa commit, gộp 6 file thành 1.
Không có jar Iceberg trên máy (như CI) thì các test này tự bỏ qua.

## 8b. Dữ liệu thật: 1 ngày đầy đủ và luồng live (2026-12-08)

**Một ngày đầy đủ.** `binance_vision_daily` với `{"symbols": ["BTC-USDT", "ETH-USDT"], "dates": ["2026-12-07"]}`:

| Bước | Kết quả | Thời gian |
|---|---|---|
| Bronze (2 file zip, 45,2 + 20,7 MB) | Tải và kiểm checksum | 10 s |
| Silver qua nhánh audit | 7.589.910 trade (BTC 5.505.288, ETH 2.084.622), 0 bị loại, 0 trùng, 0 thiếu USD | 183 s |
| Chạy lại cả DAG | 0 dòng mới (7.589.910 đã có) | 236 s |
| Gold | 5.760 cửa sổ 1 phút (2 cặp × 1.440 × {binance, ALL}) | 127 s |
| `data_quality_daily` | 7.589.910 bản ghi, 0 trùng, 0 lỗi schema, 0 gap | 199 s |

Lần đầu bước Gold bị OOM (exit 137): `applyInPandas` gom **cả ngày** BTCUSDT (≈ 5,5 triệu trade) vào một nhóm pandas,
vượt bộ nhớ ngoài heap của executor 2 GB; chia theo giờ vẫn OOM. Sửa: nhóm theo (symbol, ngày, khối 10 cửa sổ). Cửa sổ 1
phút không bao giờ vắt qua ranh giới khối nên kết quả giống hệt, còn mỗi nhóm nhỏ hơn khoảng 144 lần. `volume_z` của
ngày này còn trống vì chưa có 7 ngày trước đó làm baseline.

**Luồng live.** Normalizer Flink của R2 (ING-06) chưa xong, nên R4 dùng một cầu nối tạm
[`tools/live_bridge.py`](src/cg_batch/tools/live_bridge.py). Cầu nối gọi **nguyên** hàm `normalize_envelope` của R2 và ghi
vào đúng hai topic mà job Flink sẽ ghi. Ngày job đó chạy thì chỉ cần tắt cầu nối, job streaming không phải đổi gì.

```
Binance WS ──▶ collector R2 (host) ──▶ raw.trades.binance.v1 ──▶ live_bridge (host) ──▶ canonical.trades.v1 ──▶ stream_trades
                                                                        └──▶ dlq.normalizer.v1
```

```bash
PYTHONPATH=ingest/src python -m collectors.main --source binance                          # cần websockets
PYTHONPATH=batch/src:streaming/normalizer/src python -m cg_batch.tools.live_bridge        # --max-seconds N
kubectl apply -f batch/k8s/stream-trades.sparkapplication.yaml
```

Đo trong khoảng 6 phút đầu (BTC-USDT, ETH-USDT):

| Chỉ số | Giá trị |
|---|---|
| Lưu lượng | ≈ 4.300 trade/phút; micro-batch 60 s xử lý trong 7–8 s (lần đầu 22 s) |
| Silver | 26.096 trade (BTC 23.052, ETH 3.044) = 26.096 `event_id`, 0 thiếu USD, 0 vào quarantine, cầu nối 0 DLQ |
| Gold | Mỗi cặp 6–7 cửa sổ; tổng `trade_count` khớp đúng số dòng Silver |
| Độ trễ sàn → collector | p95 ≈ 430 ms |
| Độ trễ sàn → Kafka canonical | p95 trung bình 3,4–4,9 s, tối đa 11 s (`gold.stream_quality_1m`) |
| Mã giao dịch Binance bị hụt | 0 |
| Từ giao dịch tới Silver/Gold | ≤ khoảng 70 s (trigger 60 s + 7–8 s xử lý) |
| RAM cụm | 6,4/7,6 GB khi Kafka, Mongo, Redis, Airflow và stream cùng chạy |

## 8c. Thêm 3 luồng live: đa sàn, on-chain, order book (2026-12-15)

Phía collector và normalizer là việc của R2 (ING-10/11/12/13), đã viết trên nhánh `vinh_final` nhưng chưa merge. R4
**không chép** code đó vào nhánh mình. Để chạy thử, R4 chạy nguyên code R2 từ một worktree riêng; phía R4 chỉ thêm phần
lakehouse. Ba luồng dùng chung một driver Spark (`--with onchain --with orderbook`), vì RAM Docker không đủ cho ba app.

```
Binance / OKX / Coinbase / Kraken WS ─▶ raw.trades.<sàn>.v1 ─┐
Ethereum RPC (logs + newHeads) ────────▶ raw.eth.transfers.v1 ┼─▶ normalizer R2 ─▶ canonical.trades.v1 ──────────▶ query trades   ─▶ silver.trades, gold.*
                                                             │                  └▶ canonical.onchain_transfers.v1 ▶ query onchain  ─▶ silver.onchain_transfers
Binance depth20@1000ms ────────────────▶ raw.depth.binance.v1 ┴────────────────────────────────────────────────▶ query orderbook ─▶ silver.orderbook_snapshots
```

| Luồng | Phần R4 thêm | Ghi chú |
|---|---|---|
| 1. Trade đa sàn | Không cần code: query `trades` vốn nhận mọi sàn trong `canonical.trades.v1` | Coinbase, Kraken niêm yết theo USD nên symbol là `BTC-USD`, `ETH-USD` (khác `BTC-USDT` của Binance, OKX); so sánh chéo theo `base` |
| 2. On-chain gần real-time | [`jobs/stream_onchain.py`](src/cg_batch/jobs/stream_onchain.py), `stream.onchain_record` | Chỉ token tracked; `amount_usd` của WETH lấy giá ETH của phút block từ `silver.minute_price`, nếu chưa có thì lấy `close` ETH-USDT trong `gold.symbol_features_1m` (trade live của cùng job). Trạng thái: luồng live ghi `pending` hoặc `retracted` (reorg); job AWS ngày sau ghi `confirmed` và luồng live không hạ được dòng `confirmed` (`onchain.STREAM_WHEN_MATCHED` / `BATCH_WHEN_MATCHED`) |
| 3. Order book | [`orderbook.py`](src/cg_batch/orderbook.py), [`jobs/stream_orderbook.py`](src/cg_batch/jobs/stream_orderbook.py), bảng `silver.orderbook_snapshots` | Mỗi snapshot một dòng: giá tốt nhất, spread (bps), khối lượng và độ lệch (imbalance) của 5 / 20 mức, kèm mảng 20 mức `bids` / `asks` cho luật spoofing của R3. Payload không có giờ sự kiện nên dùng giờ collector nhận |

Tin lỗi của cả ba topic vào chung `silver.trades_quarantine` (cột `topic` phân biệt). Chạy thử:

```bash
git worktree add --detach ../cg-r2-vinh_final origin/vinh_final      # code R2, không đụng nhánh thai
# topic order book chỉ có trong registry của R2: tạo KafkaTopic từ infra/scripts/gen_topics.py của worktree đó
cd ../cg-r2-vinh_final && export PYTHONPATH="ingest/src;libs/common/src;streaming/normalizer/src"
CG_EXCHANGES__ENABLED="[binance, okx, coinbase, kraken]" python -m normalizer.local_runner --with-eth --group-id cg-r4-live
python -m collectors.main --source coinbase --symbols BTC-USD,ETH-USD --metrics-port 9112 --duration-seconds 600
python -m collectors.main --source binance_depth --metrics-port 9114 --duration-seconds 600   # tương tự: binance, okx, kraken, eth_rpc
kubectl apply -f batch/k8s/stream-trades.sparkapplication.yaml        # đã có --with onchain --with orderbook
```

Kết quả chạy thật 10 phút (12:33–12:43 UTC), 6 collector + normalizer R2 trên host, một driver Spark 1 GB trên cụm (Mongo
và Airflow web tạm tắt cho đủ RAM):

| Luồng | Silver | Ghi chú |
|---|---|---|
| Trade 4 sàn | 192.728 trade: Binance 137.972, Coinbase 34.956, OKX 17.063, Kraken 2.737 | 0 vào quarantine |
| On-chain | 12.791 transfer (USDT 5.295, USDC 4.919, WETH 2.577), tất cả `pending`, ≈ 158 triệu USD | 0 bị loại; 597 dòng WETH đầu tiên thiếu USD (2 micro-batch lúc khởi động), từ batch thứ 3 trở đi 0 thiếu |
| Order book | 1.198 snapshot (BTC-USDT 599, ETH-USDT 599 ≈ 1/giây), đủ 20 mức mỗi bên | Spread trung bình BTC 0,015 bps, ETH 0,079 bps |

Gold cho thấy ngay giá trị của luồng đa sàn. VWAP 1 phút trung bình của BTC trong 11 phút: Binance 45.820,21, OKX 45.821,05
(cặp USDT), Coinbase 45.776,34, Kraken 45.773,51 (cặp USD). Hai nhóm lệch nhau khoảng 0,1 %, đúng bằng độ lệch USDT/USD,
còn các sàn cùng loại quote thì lệch dưới 0,01 %. Mỗi micro-batch mất khoảng 3–48 s; batch lâu nhất rơi vào lúc khởi động,
lúc job còn xử lý backlog.

Quan sát về code R2 (chuyển cho R2, R4 không sửa): bộ dò lỗ hổng sequence cảnh báo 1.196 lần với depth (`lastUpdateId`
của snapshot vốn nhảy cách), 3.328 lần với OKX và 453 lần với Kraken. Khi hết `--duration-seconds`, collector dừng mà
không flush producer (Binance còn 60 tin trong hàng đợi lúc tắt). `dlq.normalizer.v1` nhận 29 tin `PARSE_ERROR`, đều là
chữ `pong` mà sàn OKX trả lời heartbeat và collector lỡ đẩy vào Kafka như dữ liệu.

Giải thích khái niệm (thế nào là kết quả đúng, cần xây những gì): [`LIVE_FLOWS_EXPLAINED.md`](LIVE_FLOWS_EXPLAINED.md).
Cách đọc từng luồng, phát hiện bất thường và kiểm tra chương trình đọc đúng: [`FLOW_CHECKS.md`](FLOW_CHECKS.md)
(`python -m cg_batch.tools.flow_checks`).

## 9. Hạn chế

- **Cầu nối live là tạm thời:** chạy trên host, một tiến trình, không khử trùng (Silver MERGE lo việc đó) và không có
  metric. Bản chính thức là normalizer Flink của R2 (ING-06).
- **RAM:** Docker 7,6 GB không đủ cho Kafka + stream + một job batch cùng lúc (cụm đã treo một lần). Trên laptop nên
  dừng stream trước khi chạy DAG.
- **Cặp không phải USD** trong luồng live có `quote_qty_usd = null` cho tới khi có klines của ngày đó.
- **Cổng audit** mới áp dụng cho `silver.trades`; `silver.onchain_transfers` vẫn MERGE thẳng.
- **Code R2 chưa merge:** ba luồng mới cần collector và normalizer trên nhánh `vinh_final`. Topic `raw.depth.binance.v1`
  chưa có trong registry của `main`, nên `stream_orderbook.TOPIC` đang ghi cứng tên topic.
- **Giá WETH lúc khởi động:** vài micro-batch đầu tiên chạy trước khi query `trades` ghi được giá phút, nên một số dòng WETH có
  `amount_usd = null` cho tới khi job AWS ngày hôm sau điền vào.
- **Gộp file trên cụm:** các bảng hiện còn ít file nên lần chạy thật chưa có gì để gộp; việc gộp mới được chứng minh
  trong test. Xóa snapshot cũ cũng chưa chạy trên cụm (giữ lại lịch sử tháng 11).
- **`missing_ids`** chỉ thấy lỗ hổng bên trong một phút, không thấy ở ranh giới hai phút.
