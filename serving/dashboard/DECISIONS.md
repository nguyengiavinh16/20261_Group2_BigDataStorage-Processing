# MLS-02 — ADR: dashboard local bằng JavaScript modules và SVG

Trạng thái: triển khai; R5 chịu trách nhiệm. Ngày: 2026-12-15.

Chọn FastAPI phục vụ HTML/CSS/JavaScript ES modules cùng origin. Biểu đồ giá/volume dùng SVG.
Không cần Node runtime trong image, npm build hay CDN chart. Node chỉ chạy unit test.
Grafana là dashboard giám sát O5/O7, lấy metric Gold snapshot từ API qua Prometheus của R1.

Đánh đổi: quản lý state/reconnect bằng JavaScript thuần; cần kiểm thử tương tác trình duyệt riêng.
Code chức năng và render biểu đồ tách thành module để kiểm thử logic không cần DOM.
Không tìm thấy `_backup/` trong workspace nên không xác nhận đã tái dùng dashboard W1.

## Wireframe

```text
[CryptoGuard] Feed | Tổng quan | Hồ sơ | Thị trường | Chất lượng | Grafana   [Tra ví]

Feed O1                 Case O2                       Wallet O3
[severity][type][symbol] [symbol / sàn / max risk]     [address / snapshot date]
[KPI theo thời gian]    [giá + volume ±30 phút]       [risk / taint / label sources]
[WS alert mới]          [reasons + value + threshold] [nearest bad / hop count]
[cursor tải thêm]       [các alert của case]          [đường đi / thiếu cạnh]

Market O5               Data quality O7
[top symbol / exchange] [lọc nguồn]
[volume_z theo giờ UTC] [tỷ lệ hợp lệ theo ngày]
[thiếu baseline = —]    [duplicates/schema/gaps/DLQ]
```

Replay luôn có banner run ID. `?demo=1` sinh dữ liệu giả và có banner riêng.
Không đổi nhãn dữ liệu lịch sử thành live để làm dashboard có dữ liệu.
