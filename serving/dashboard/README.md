# Dashboard CryptoGuard

JavaScript ES modules + SVG, FastAPI phục vụ ở `/ui/`, không cần build.
Xem [hướng dẫn chạy](../README.md), [API](../API.md), [ADR và wireframe](DECISIONS.md).

- `#/feed`: alert feed REST + WebSocket, lọc severity/type/symbol, cursor tải thêm.
  Sau khi lọc, các cảnh báo pump cùng run và case nằm trên một dòng với số
  cảnh báo và mẫu có điểm cao nhất. Mở case để xem chi tiết. Mỗi case chỉ
  bật thông báo pump critical đầu tiên trong 300 case gần nhất của phiên.
  Pha xả, số liệu tổng hợp và bản ghi lưu trữ vẫn tính riêng từng cảnh báo.
- `#/overview`: thống kê alert trong 14 ngày; replay lấy mốc từ alert mới nhất của run đang chọn.
- `#/model`: kết quả MLS-08 từ MLflow đã lưu và điểm replay qua API; biểu đồ score, ngưỡng,
  giá/volume, heatmap, SHAP, metric và phân chia dữ liệu; lọc mã và thời gian theo dữ liệu.
- `#/cases`, `#/cases/<id>`: case và biểu đồ giá/volume ±30 phút, reasons/alert liên quan.
- `#/wallets/<addr>`: risk, taint, nguồn nhãn, nearest bad và graph nếu R4 đã export cạnh.
- `#/market`: top symbol/sàn theo feature có sẵn và heatmap volume_z giờ UTC.
- `#/quality`: O7 theo nguồn/ngày. Link Grafana đọc cấu hình API `/settings`.

Với dữ liệu đính kèm, chạy `bash serving/run-local.sh` và mở
<http://localhost:8000/ui/index.html?mode=replay&replay_run_id=r5-attached-gold-v1#/model>.
`mode` và `replay_run_id` giữ nguyên trên mọi request/socket khi chuyển trang.
`?demo=1` là dữ liệu giả dùng kiểm tra UI feed/case/wallet, không phải export Gold.

API transport có timeout, error status và reconnect WebSocket. Chuỗi dữ liệu đưa vào HTML đều escape.
UI giữ microseconds khi gọi API và format ở rìa. 404 wallet không được trình bày như ví sạch.
Ví ở export hiện tại có thể không có cạnh liên quan; trang ví hiển thị việc thiếu dữ liệu graph.

```bash
node --test serving/dashboard/test
```

Test gồm helper, contract-shaped demo, transport giữ run, biểu đồ model và filter. Đã kiểm tra Chrome headless;
SLA UI ≤2 giây/case <2 giây cần kiểm tra trên cluster thật. Fonts ngoài chỉ ảnh hưởng hình thức;
CSS có font fallback để trang vẫn dùng được khi offline.
