# Quyết định: stack dashboard và cơ chế đẩy alert (MLS-02)

> Ghi chú: đây là ADR ngắn của R5. Nếu team duyệt, chuyển sang `docs/decisions/ADR-0006-dashboard-stack.md` (CODEOWNERS: `docs/decisions/` cần duyệt của cả 5 vai trò).

## Bối cảnh

Cần 3 trang (feed live, trang case có biểu đồ, trang ví) trong khoảng 1 tuần làm việc, do 1 người phụ trách, chạy trên kind và sau đó trên GCP. Giảng viên chấm, nên code phải dễ đọc và ít bước build.

## Quyết định 1: HTML + JavaScript thuần, phục vụ bằng FastAPI `StaticFiles`

| Phương án | Ưu | Nhược |
|---|---|---|
| **A. HTML/JS thuần + Chart.js (chọn)** | Không có bước build, một process phục vụ cả API lẫn UI, dễ đọc, không cần Node trong image | Không có component framework, phải tự quản lý trạng thái |
| B. React + Vite | Quen thuộc với nhiều người, hệ sinh thái lớn | Thêm Node toolchain, build image phức tạp hơn, nhiều phần để học |
| C. Chỉ Grafana | Không viết UI | Không làm được feed có ngữ cảnh, không hiển thị lý do một cách có cấu trúc, không đáp ứng O2 |

Chọn **A**. Chart.js được tải từ cdnjs với phiên bản cố định (`// VERIFY` trước khi deploy: xác nhận phiên bản trên cdnjs). Mọi nội dung từ API được chèn bằng `textContent`, không dùng `innerHTML`, để tránh XSS từ dữ liệu alert.

**Hệ quả:** `serving/Dockerfile` phải copy `serving/dashboard/` vào image. Đường dẫn được cấu hình bằng `CG_DASHBOARD_DIR`.

## Quyết định 2: feed live bằng polling Mongo mỗi 1 giây, không dùng change stream

Change stream của MongoDB yêu cầu replica set. Cụm kind local đang chạy Mongo standalone (`infra/`, R1), nên change stream không khả dụng ở P1–P3. Polling mỗi 1 s:
- hoạt động trên Mongo standalone,
- độ trễ ≤ 1 s + thời gian sink ghi (≈ vài trăm ms), nằm trong mục tiêu ≤ 2 s,
- chi phí thấp: một truy vấn có index `detected_at_ts_us` cho mỗi client mỗi giây. Với vài client demo, không đáng kể.

**Đánh đổi:** không scale tốt khi có hàng trăm client. Nếu P4 đưa Mongo lên replica set, có thể chuyển sang change stream mà không đổi giao thức WebSocket (client không biết khác biệt).

## Quyết định 3: không gửi backlog qua WebSocket

Feed chỉ đẩy alert mới sau khi client kết nối. Lịch sử đi qua `GET /alerts` có phân trang. Tách hai kênh giúp mỗi kênh có ngữ nghĩa rõ ràng và tránh gửi lại hàng nghìn bản ghi khi client reconnect.

## Hệ quả và việc còn lại

- R1 phải để `serving/dashboard/` được copy vào image (đã làm trong `serving/Dockerfile`).
- Trang "Dashboard thị trường" (O5) và "Chất lượng dữ liệu" (O7) dùng Grafana/Superset, không nằm trong UI này.
- Cần kiểm tra thực tế độ trễ ≤ 2 s trên cụm kind khi có sink chạy (MLS-05 acceptance).
