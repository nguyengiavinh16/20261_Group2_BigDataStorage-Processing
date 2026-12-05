# Hợp đồng Metric Prometheus (`METRICS.md`)

- **FILE:** `infra/monitoring/METRICS.md`
- **THUỘC PHẦN:** Người 1 – Hạ tầng & Giám sát (Hợp đồng chung cho Người 2, 3, 5)
- **NÓ LÀM GÌ:** Quy định chính xác tên metric, kiểu dữ liệu và nhãn (`labels`) mà các service Python/Flink phải phát ra ở cổng `9100` (`/metrics`). Hãy tưởng tượng Grafana là bảng đồng hồ trên xe hơi (tốc độ, nhiệt độ máy, đèn báo xăng): muốn kim đồng hồ nhảy đúng, dây cảm biến từ động cơ (code của Người 2, 3, 5) phải cắm đúng ổ và gửi đúng tên tín hiệu trong bảng này.
- **VÌ SAO CẦN:** Nếu Collector đặt tên là `binance_msgs` còn Grafana lại tìm `cg_collector_messages_total`, biểu đồ sẽ trống trơn và cảnh báo (Alert) sẽ không bao giờ kêu.
- **ĐẦU VÀO / ĐẦU RA:** Các app dùng `common/metrics.py` phát HTTP tại `:9100/metrics` → Prometheus thu thập mỗi 15 giây → Grafana vẽ dashboard **O8 (System)** và **O7 (Data Quality)**.
- **THUẬT NGỮ:**
  - `Counter`: Bộ đếm chỉ tăng (như công-tơ-mét quãng đường xe chạy), dùng với hàm `rate()` để tính tốc độ mỗi giây.
  - `Gauge`: Con số tăng giảm tùy lúc (như số người đang xem livestream hoặc trạng thái đang kết nối `1` / mất kết nối `0`).
  - `Histogram`: Chia dữ liệu vào các "xô" (`bucket`) theo khoảng giá trị (ví dụ độ trễ `< 100ms`, `< 1000ms`, `< 10000ms`) để tính phân vị `p50`, `p95`, `p99`.

---

## 1. Bảng hợp đồng Metric bắt buộc

### 1.1 Nhóm Collector (`ingest/collectors/*` – Người 2)

| Tên metric | Kiểu | Labels | Ý nghĩa dễ hiểu | Dùng ở đâu |
|---|---|---|---|---|
| `cg_collector_messages_total` | Counter | `source` (`binance`, `coinbase`, `kraken`, `okx`, `eth`) | Tổng số bản tin thô nhận được từ WebSocket của sàn/RPC kể từ lúc bật pod. | Dashboard O8 (msg/s), Alert mất luồng |
| `cg_collector_reconnects_total` | Counter | `source` | Số lần Collector bị đứt mạng và phải tự kết nối lại. | Dashboard O8 |
| `cg_collector_connected` | Gauge | `source` | Trạng thái kết nối hiện tại: `1` = đang nối tốt, `0` = đang đứt mạng. | Dashboard O8 |
| `cg_collector_gaps_total` | Counter | `source` | Số khoảng trống (`gap`) phát hiện được khi `trade_id` / `sequence` bị nhảy cóc (mất dữ liệu giữa chừng). | Dashboard O7 (Data Quality) |
| `cg_collector_last_message_ts` | Gauge | `source` | Thời điểm nhận bản tin gần nhất, tính bằng **Unix epoch giây** (ví dụ `time.time()`). | Dashboard O8, kiểm tra luồng bị treo |

### 1.2 Nhóm Normalizer (`streaming/normalizer/*` – Người 2)

| Tên metric | Kiểu | Labels | Ý nghĩa dễ hiểu | Dùng ở đâu |
|---|---|---|---|---|
| `cg_normalizer_in_total` | Counter | `source` | Tổng số bản ghi thô Normalizer đọc vào từ `raw.*`. | Dashboard O8, O7 |
| `cg_normalizer_out_total` | Counter | `source` | Tổng số bản ghi sạch đã chuẩn hóa và ghi ra `canonical.*`. | Dashboard O8, O7 |
| `cg_normalizer_dlq_total` | Counter | `source`, `reason` | Tổng số bản ghi bẩn/lỗi schema bị đẩy vào `dlq.*` (ví dụ `reason="MISSING_FIELD"`, `"BAD_JSON"`, `"UNKNOWN_SYMBOL"`). | Dashboard O8, O7, Alert DLQ tăng |
| `cg_normalizer_duplicates_total` | Counter | `source` | Tổng số bản ghi trùng `event_id` đã bị lọc bỏ (thường tăng khi Collector vừa reconnect). | Dashboard O7 (% trùng lặp) |
| `cg_normalizer_lag_ms` | Histogram | *(không bắt buộc, hoặc `source`)* | Độ trễ tính bằng **mili-giây** từ lúc Collector nhận (`ingest_ts`) tới lúc Normalizer xử lý xong. | Dashboard O8, O7 |

### 1.3 Nhóm Detector (`streaming/detector/*` – Người 3)

| Tên metric | Kiểu | Labels | Ý nghĩa dễ hiểu | Dùng ở đâu |
|---|---|---|---|---|
| `cg_detector_trades_total` | Counter | *(không có)* | Tổng số giao dịch chuẩn hóa (`canonical.trades`) đi qua Detector. | Dashboard O8 |
| `cg_detector_windows_total` | Counter | `window` (`1m`, `5m`) | Tổng số cửa sổ thời gian đã đóng và tính xong feature. | Dashboard O8 |
| `cg_detector_alerts_total` | Counter | `alert_type` (`PUMP_SUSPECTED`, `DUMP_PHASE`, `WASH_TRADING_SUSPECTED`, ...) | Tổng số cảnh báo gian lận đã phát ra topic `alerts`. | Dashboard O8 |
| `cg_detector_late_events_total` | Counter | *(không có)* | Tổng số bản ghi đến trễ hơn `watermark` (5 giây) nên bị đẩy sang `late.trades`. | Dashboard O7 (Late events) |
| `cg_detector_event_to_alert_ms` | Histogram | *(không có)* | Tổng độ trễ đầu-cuối (**mili-giây**) từ lúc lệnh khớp trên sàn (`event_ts_ms`) tới lúc phát ra cảnh báo (`detected_at`). | Dashboard O8 (p50/p95/p99), Alert > 10s |

### 1.4 Nhóm Sink & Serving API (`serving/*` – Người 5)

| Tên metric | Kiểu | Labels | Ý nghĩa dễ hiểu | Dùng ở đâu |
|---|---|---|---|---|
| `cg_sink_written_total` | Counter | `sink` (`mongo_alerts`, `mongo_cases`, `redis_features`, ...) | Số bản ghi đã lưu thành công xuống database phục vụ người dùng. | Dashboard O8 |
| `cg_api_requests_total` | Counter | `path` (`/alerts`, `/cases`, ...), `status` (`200`, `404`, `500`) | Số lượt gọi HTTP REST API theo đường dẫn và mã kết quả. | Dashboard O8 |
| `cg_api_ws_clients` | Gauge | *(không có)* | Số trình duyệt đang mở kết nối WebSocket `/ws/alerts` để xem cảnh báo trực tiếp. | Dashboard O8 |

---

## 2. Lưu ý quan trọng khi khai báo Histogram (tránh bẫy đơn vị mili-giây!)

Thư viện `prometheus_client` trong Python mặc định chia các mức `buckets` theo **giây** (`0.005` đến `10.0`). Vì hai metric độ trễ của chúng ta dùng đơn vị **mili-giây (`_ms`)**, nếu quên truyền `buckets=...` thì mọi độ trễ > 10ms sẽ rơi hết vào xô `+Inf` và Grafana không tính được `p95`!

Hãy khai báo `buckets` rõ ràng như sau:

```python
from common.metrics import Histogram

# Cho Normalizer (từ vài ms tới 30 giây)
NORMALIZER_LAG_MS = Histogram(
    "cg_normalizer_lag_ms",
    "Do tre tu ingest_ts toi khi chuan hoa xong (ms)",
    buckets=(5, 10, 25, 50, 100, 250, 500, 1000, 2500, 5000, 10000, 30000),
)

# Cho Detector (từ 100ms tới 60 giây; ngưỡng SLA p95 là 10000ms = 10s)
EVENT_TO_ALERT_MS = Histogram(
    "cg_detector_event_to_alert_ms",
    "Do tre tu event_ts tren san toi luc phat alert (ms)",
    buckets=(100, 250, 500, 1000, 2000, 3500, 5000, 7500, 10000, 15000, 30000, 60000),
)
```

---

## 3. Quy ước cổng Metric trên Docker Compose và Kubernetes

- **Biến môi trường:** `METRICS_PORT=9100` (đã có trong `common/config.py` và `docker-compose.yml`).
- **Hàm khởi chạy:** Gọi `start_metrics_server()` từ `common/metrics.py` một lần khi khởi động tiến trình.
- **Trên Kubernetes:** Mọi Deployment của nhóm trong `infra/k8s/40-apps/` đều mở cổng container tên `metrics` (`containerPort: 9100`), được `PodMonitor` trong `infra/k8s/50-monitoring/` tự động tìm và thu thập.
