# ADR-0010 — Quy đổi BTC trong replay lịch sử

**Đề xuất, chờ R2, R3, R4 và R5 duyệt.** Áp dụng cho ING-07, DET-07, BAT-03 và MLS-06.

## Vấn đề

Trong 318 ứng viên của R5, 314 vụ có dữ liệu giao dịch và đều dùng BTC làm
đồng định giá. Replay strict USD loại cả 314 vụ. Đổi nhãn thành USDT sẽ
làm sai cặp giao dịch. Dùng giá đóng cửa của phút đang giao dịch sẽ đưa
thông tin tương lai vào giá trị USD.

## Đề xuất

Giữ nguyên mặc định strict USD và đường live. Tách thử nghiệm
`btc-previous-closed-1m-v1` bằng hai cờ của R2 và R5. Giữ nguyên symbol,
quote, giá và khối lượng gốc. Với giao dịch trong phút M, nhân
`quote_qty` với giá đóng cửa BTCUSDT của phút M−1 để điền trường
`quote_qty_usd` hiện có. USDT được tính theo quy ước 1 USD của MVP.
R4 cấp kline ngày D và D−1, kể cả khi ngày giao dịch trước đó cách D nhiều ngày.
Không dùng giá cũ hơn, giá tương lai hay số 0 thay tỷ giá thiếu.

R2 ghi manifest theo từng phút. R5 đối chiếu với số trade và volume USD trên
feature Binance do R3 phát, xác nhận run ID và ngày đối chứng rồi mới xét từng
sự kiện. Không dùng alert hoặc điểm z để chọn vụ. Cần chờ detector và sink
hoàn tất vì manifest đầu vào không chứng minh alert đã được tiêu thụ hết.

## Phạm vi kết quả

Không thay schema, topic, rule, baseline hay dữ liệu lịch sử đã lưu. Gold
hiện dùng giá đóng cửa cùng phút, nên không dùng trực tiếp volume Gold làm
chuẩn so sánh cho thử nghiệm này. Chỉ so sánh độ khớp giữa các phép tính
cùng chính sách tỷ giá. Chưa gộp kết quả với O6 strict USD.

Muốn quay về mặc định, bỏ các tùy chọn BTC và dùng run mới. Xem
[hướng dẫn chạy và kiểm chứng](../../ml/docs/R5_COMMANDS.md#replay-btc).
