# Giải thích các Dashboard Grafana (`O8` và `O7`)

- **FILE:** `infra/monitoring/grafana/dashboards/README.md`
- **THUỘC PHẦN:** Người 1 – Hạ tầng & Giám sát
- **NÓ LÀM GÌ:** Vì định dạng `.json` không cho phép viết dòng chú thích (`#`), tài liệu này đóng vai trò "sách hướng dẫn sử dụng" cho từng ô biểu đồ (panel) trong hai file `system_o8.json` và `data_quality_o7.json`.
- **VÌ SAO CẦN:** Khi đứng thuyết trình trước giảng viên hoặc khi hệ thống gặp sự cố, bất kỳ thành viên nào trong nhóm nhìn vào biểu đồ cũng giải thích được ngay con số đó tính từ đâu và khi nào là bất thường.
- **ĐẦU VÀO / ĐẦU RA:** Đọc metric từ datasource `Prometheus` (`uid: prometheus`) theo đúng hợp đồng tại [`../../METRICS.md`](../../METRICS.md).
- **CÁCH CHẠY:**
  - Local: `docker compose --profile apps --profile monitoring up -d` → mở `http://localhost:3000` (tài khoản `admin` / mật khẩu trong `.env`, mặc định `admin123`) → vào thư mục **CryptoGuard**.
  - Kubernetes: Tạo ConfigMap từ 2 file `.json` này và gắn nhãn `grafana_dashboard: "1"` (xem hướng dẫn trong `infra/k8s/50-monitoring/`).

---

## 1. Dashboard `CryptoGuard – System (O8)` (`system_o8.json`)

Đây là **bảng đồng hồ buồng lái** chứng minh hệ thống chịu tải cao, độ trễ thấp và tự phục hồi khi pod chết (Output **O8** trong project brief).

| Panel | Tên ô biểu đồ | Công thức PromQL chính | Ý nghĩa dễ hiểu & Cách đọc khi demo |
|---|---|---|---|
| **1** | Collector Throughput – Tin nhắn / giây theo nguồn | `sum by (source) (rate(cg_collector_messages_total[1m]))` | Giống đồng hồ đo lưu lượng nước đầu nguồn: mỗi sàn (Binance, Coinbase...) đang đẩy về bao nhiêu giao dịch mỗi giây. Khi demo kill pod Collector, đường này sụt xuống rồi tự vọt lên lại. |
| **2** | Trạng thái kết nối Collector | `max by (source) (cg_collector_connected)` | Đèn xanh (`CONNECTED = 1`) nghĩa là đường ống WebSocket tới sàn đang thông; đèn đỏ (`DISCONNECTED = 0`) nghĩa là đang đứt mạng. |
| **3** | Tuổi bản tin gần nhất (giây) | `time() - max by (source) (cg_collector_last_message_ts)` | Đếm xem đã bao nhiêu giây kể từ lần cuối nhận tin. Bình thường chỉ `0–2s`; nếu vọt lên `> 60s` màu đỏ tức là kết nối bị "treo ngầm". |
| **4** | Số lần Reconnect WebSocket (1h) | `sum by (source) (increase(cg_collector_reconnects_total[1h]))` | Số lần Collector tự nối lại trong 1 giờ qua (ví dụ sau khi sàn ngắt định kỳ 24h hoặc mạng chập chờn). |
| **5** | Normalizer Rate – In / Out / DLQ | `rate(cg_normalizer_{in,out,dlq}_total[1m])` | So sánh lượng hàng thô đi vào nhà máy sơ chế (`In`), lượng hàng sạch đi ra (`Out`), và lượng phế phẩm (`DLQ`). Bình thường đường `Out` bám sát đường `In`. |
| **6** | Detector Alerts / giây theo loại | `sum by (alert_type) (rate(cg_detector_alerts_total[1m]))` | Khi chạy replay một vụ pump-and-dump thật, cột `PUMP_SUSPECTED` và sau đó là `DUMP_PHASE` sẽ bật lên rõ rệt. |
| **7** | Độ trễ Event → Alert (p50 / p95 / p99) | `histogram_quantile(0.95, sum by (le) (rate(cg_detector_event_to_alert_ms_bucket[5m])))` | **Chỉ số ăn điểm quan trọng nhất của O1/O8:** tổng thời gian từ lúc lệnh khớp trên sàn tới lúc cảnh báo phát ra. Mục tiêu của nhóm là đường **p95 nằm dưới vạch đỏ 10.000 ms (10 giây)**. |
| **8** | Độ trễ Ingest → Normalize | `histogram_quantile(..., rate(cg_normalizer_lag_ms_bucket[5m]))` | Đo riêng thời gian khâu chuẩn hóa mất bao nhiêu mili-giây để biết nếu chậm thì lỗi ở Normalizer hay ở Detector. |
| **9** | FastAPI Requests / giây | `sum by (path, status) (rate(cg_api_requests_total[1m]))` | Lưu lượng người dùng hoặc giao diện web gọi API (`/alerts`, `/cases`, `/wallets/...`) và có bị lỗi `500` nào không. |
| **10** | Detector, Sink & WebSocket Clients | `cg_sink_written_total`, `cg_api_ws_clients`, `cg_detector_trades_total` | Cho biết bao nhiêu cảnh báo đã ghi an toàn vào MongoDB/Redis và có bao nhiêu màn hình đang xem trực tiếp qua WebSocket. |
| **11** | Kafka Consumer Lag | `sum by (consumergroup, topic) (kafka_consumergroup_lag)` | Số thư còn ứ đọng trong bưu điện Kafka chưa kịp đọc (hiện số liệu khi bật `kafka-exporter` trên K8s hoặc stress test). |

---

## 2. Dashboard `CryptoGuard – Data Quality (O7)` (`data_quality_o7.json`)

Đây là **bằng chứng xử lý chữ V thứ 4 – Veracity (dữ liệu bẩn)** trong Big Data (Output **O7** trong project brief).

| Panel | Tên ô biểu đồ | Công thức PromQL chính | Ý nghĩa dễ hiểu & Cách đọc khi demo |
|---|---|---|---|
| **1** | Tỷ lệ trùng lặp – Duplicate Rate (%) | `100 * rate(cg_normalizer_duplicates_total[5m]) / rate(cg_normalizer_in_total[5m])` | Phần trăm bản tin bị gửi lặp (thường tăng vọt ngay lúc Collector vừa reconnect lại WebSocket) đã được bộ lọc `event_id` chặn lại, không làm sai lệch khối lượng giao dịch. |
| **2** | Tỷ lệ lỗi Schema / DLQ (%) | `100 * rate(cg_normalizer_dlq_total[5m]) / rate(cg_normalizer_in_total[5m])` | Phần trăm bản tin bị hỏng JSON, thiếu giá/khối lượng, hoặc mã coin lạ. Bình thường xấp xỉ `0%`; nếu vọt lên `> 1%` nghĩa là sàn vừa đổi cấu trúc API. |
| **3** | Số lần đứt quãng dữ liệu – Gaps (15m) | `sum by (source) (increase(cg_collector_gaps_total[15m]))` | Đếm số lần `trade_id` bị nhảy cóc (ví dụ đang 100 nhảy lên 105 → mất 4 lệnh). Khi có gap, cửa sổ phút đó sẽ được gắn cờ `incomplete=true`. |
| **4** | Bản ghi đến trễ hơn Watermark – Late Events | `rate(cg_detector_late_events_total[5m])` | Những giao dịch bị kẹt mạng đến trễ quá mốc `watermark` (5 giây) nên cửa sổ đã đóng sổ; hệ thống tách riêng sang `late.trades` thay vì cộng nhầm vào phút sau. |
| **5** | Bản ghi vào DLQ theo nguồn & lý do | `sum by (source, reason) (increase(cg_normalizer_dlq_total[15m]))` | Chỉ rõ nguồn nào đang gửi rác và vì lý do gì (`MISSING_FIELD:px`, `BAD_JSON`...) để sửa đúng adapter của sàn đó. |
| **6** | Bảng tổng kết chất lượng dữ liệu (1h) | `increase(...[1h])` cho cả 6 chỉ số | Hàng 6 ô số lớn tổng hợp 1 giờ qua (Tổng tin thô, Tin sạch, Tin trùng, Tin lỗi DLQ, Gaps, Tin trễ) — rất tiện để chụp màn hình đưa thẳng vào slide báo cáo cuối kỳ! |
