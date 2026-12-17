# API R5

OpenAPI `/docs`. Thời gian JSON là số nguyên epoch microseconds UTC; UI tự format.
Alert/feature/wallet bỏ `_id`, `_stored_at_ts_us`, `computed_at` và các field nội bộ.
Responses alert và wallet validate lại bằng JSON Schema v1.

| Route | Response và tham số |
|---|---|
| `GET /alerts` | `{items: AlertV1[], next_cursor}`; cursor, limit 1–500; symbol, exchange, alert_type, severity, min_risk, from/to_ts_us |
| `GET /alerts/{alert_id}` | AlertV1 hoặc 404 |
| `GET /cases` | `{items, next_cursor}`; status, symbol, cursor, limit 1–200; open sort max_risk, còn lại sort last_alert_ts_us |
| `GET /cases/{case_id}` | `{case, alerts, features}`; feature từ first alert −30 phút đến last alert +30 phút, tối đa 2.000 cửa sổ |
| `GET /symbols/{symbol}/features` | `{items: SymbolFeatures1mV1[]}` tăng dần; exchange mặc định ALL, from/to_ts_us, limit ≤2.000 |
| `GET /wallets/{address}/risk` | WalletRiskV1; address lowercase 0x+40 hex; 404 là chưa có record, không phải kết luận sạch |
| `GET /wallets/{address}/graph` | address, as_of_date, nodes, edges, path; hops 1–3, path null khi thiếu cạnh hoặc không tìm thấy |
| `GET /market/summary` | top_symbols, volume_z_hourly, rows, truncated; from/to_ts_us, limit ≤20.000; chỉ tổng hợp feature có sẵn |
| `GET /data-quality` | items, truncated; source, from/to_date ISO, limit ≤5.000; đọc snapshot Gold R4 |
| `GET /model/summary` | status; khi ready: model_version, training_run_id, training_source_run_id, replay_run_id, thresholds, training_metrics, SHAP, splits, evaluation_params và counts; chỉ đọc kết quả đã lưu của replay đang chọn |
| `GET /model/scores` | items, truncated; symbol bắt buộc, exchange mặc định binance, from/to_ts_us, limit 1–10.000; cửa sổ mới nhất tăng dần theo thời gian, ghim model_version của summary |
| `GET /settings` | grafana_url cho UI; không expose cấu hình/credentials khác |
| `GET /health`, `/metrics` | sức khỏe tiến trình và Prometheus exposition |
| `WS /ws/alerts` | Một AlertV1 JSON mỗi message; symbol, alert_type, severity, min_risk; không có envelope/heartbeat |

Mặc định API chỉ đọc live. Tất cả query phục vụ alert/case/feature và WebSocket có thể chọn
`mode=replay&replay_run_id=<id>`. Không chọn run thì replay bị từ chối. Wallet và O7 là snapshot chung.
Cursor chỉ có nghĩa khi giữ nguyên bộ lọc/sort. Cursor dựa trên tuple (sort value, _id) để không mất record khi trùng thời gian/điểm.

Hai endpoint model không chạy inference trong HTTP. Live hoặc replay chưa có model trả status
`unavailable` và danh sách scores rỗng; không tự lấy model từ run khác. Scores là metadata phục vụ UI,
không phải thay đổi Kafka contract. `isolation_forest_score` là anomaly score thô; chỉ XGBoost
có score trong [0,1]. `training_metrics` giữ nguyên phạm vi đánh giá trong training report,
có thể khác số cửa sổ và số lần vượt ngưỡng của replay đang xem.

WebSocket poll theo timestamp **lúc sink ghi Mongo** (field nội bộ) và `_id`, không theo thời gian detector.
Nhờ vậy alert backlog vẫn xuất hiện, và một batch có cùng timestamp không kẹt ở giới hạn trang.
Khi mất kết nối, UI retry từ 0,5 đến 10 giây; REST cung cấp lịch sử. Chưa có replay cursor xuyên reconnect.
Poll mặc định 0,5 giây; mục tiêu ≤2 giây vẫn cần đo với Mongo/Kafka thật.
