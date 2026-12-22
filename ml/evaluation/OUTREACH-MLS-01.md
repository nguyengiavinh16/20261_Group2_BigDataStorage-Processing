# Nội dung xin duyệt MLS-01 — protocol và danh sách vụ

Cập nhật 21/12/2026. Bản nháp để R5 gửi cho R3/R4 và nhóm review; chưa tự gửi tin nhắn.

R5 đã chuẩn bị protocol trong [ml/README.md](../README.md), logic chọn vụ/đối chứng/metric
và [CSV 318 ứng viên](pump_events_candidates.csv) từ Gold R4. File hiện không còn chỉ có header:
cả 318 dòng quote BTC, 314 có `has_trade_data=True` và 4 dòng False.
Các cờ metadata chưa chứng minh có đủ giao dịch/feature quanh từng vụ trong export hiện tại.

Đề nghị nhóm xác nhận trong PR:

1. **Cohort và coverage:** R3/R4 kiểm tra symbol, sàn, nguồn nhãn, thời điểm thông báo,
   ngày có dữ liệu và cờ `has_trade_data`; ghi từng lý do loại. Mục tiêu ít nhất 5 vụ dùng được,
   vẫn báo độ bất định khi ít sự kiện.
2. **Quy ước USD:** giữ strict USD mặc định. Bản R3 mới đã có luồng thử nghiệm BTC dùng giá
   đóng BTCUSDT phút trước và manifest; R2–R5 cần duyệt ADR-0010 và cohort trước nghiệm thu.
   Báo cáo BTC tách O6 USD; không đổi nhãn BTC thành USDT hay dùng Gold cũ thay bằng chứng replay mới.
3. **Đối chứng:** 1 ngày cùng symbol cho mỗi vụ, chọn xác định ngoài khoảng ±2 ngày quanh mọi nhãn
   cùng cặp; đếm mẫu số theo cặp symbol/ngày thực sự có coverage.
4. **Match và metric:** cửa sổ mặc định −10 đến +30 phút theo event-time; chỉ pump tính là phát hiện.
   Strict USD giữ luật hiện hành; thử nghiệm BTC chấm Binance và loại bản tổng hợp ALL khỏi metric.
   Báo recall, precision, precision@10, trung vị độ trễ, alert sai/ngày và danh sách vụ dùng/bị loại.
5. **Bằng chứng:** lưu version, run ID, tham số match, danh sách nhãn/đối chứng và kết quả MLflow.
   Manifest/feature/alert của replay phải cùng run, Flink và sink đã hoàn tất.

R3 xác nhận luật phát hiện/match; R4 xác nhận dữ liệu và đối chứng; R2 xác nhận manifest/tỷ giá;
R5 tổng hợp số vụ hợp lệ và ghi kết quả phê duyệt trong PR. Chưa đánh dấu MLS-01 hoàn tất trước khi
nhóm đồng ý protocol theo tiêu chí của `team/05-ml-serving-evaluation.md`.
