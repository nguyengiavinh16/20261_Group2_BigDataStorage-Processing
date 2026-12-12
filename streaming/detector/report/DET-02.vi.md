# DET-02 · Đối chiếu feature Flink và Spark

**12/12/2026 · R3 · GVT-BTC và GTO-BTC**

**Kết luận.** Với cùng 14.052 giao dịch đã quy đổi USD, Spark và Flink khớp toàn bộ 2.624 bản ghi feature thô. Đã kiểm tra cả Binance và ALL. Hai cột điểm khớp ở 2.556 bản ghi. Còn 68 bản ghi GTO cần thống nhất cách xử lý khi thiếu baseline theo giờ. Chưa thể kết luận hai luồng từ dữ liệu thô đến Gold tương đương.

## Kết quả

| Dữ liệu | Giao dịch | Feature thô khớp | Khớp cả baseline và z-score |
|---|---:|---:|---:|
| GVT-BTC · 16–17/09/2020 | 11.340 | 1.962/1.962 | 1.962/1.962 |
| GTO-BTC · 02–03/11/2020 | 2.712 | 662/662 | 594/662 |
| GTO-BTC · Lặp lại với baseline kiểm thử | 2.712 | 662/662 | 662/662 |

- Mỗi dòng feature ứng với một cặp, một sàn hoặc ALL và một phút có giao dịch. Không có khóa thiếu, thừa, trùng hay bản sửa trong ba lượt trên.
- Tất cả trường thô khớp, gồm OHLC, VWAP, số lệnh, volume cơ sở và USD, phần trăm biến động, tỷ lệ mua chủ động, thời gian và cờ hoàn chỉnh. Sai số tuyệt đối lớn nhất trên các cặp giá trị số hữu hạn là 0, đạt yêu cầu dưới 10⁻⁹. Vị trí null được kiểm tra riêng.
- Đã đọc lại dữ liệu Kafka, xác minh schema, key, tập `event_id` và nội dung từng giao dịch trước khi so kết quả. Mã lượt và đồng hồ xử lý không phải cột nghiệp vụ của Gold.

## Vì sao GTO lệch 68 bản ghi?

Ngày nền 01/11 không có đủ mẫu để tạo snapshot cho các giờ 01, 02, 08 và 10 UTC. Trong 68 cửa sổ đó, R3 dùng EMA từ các phút trước. [R4 apply_baseline](https://github.com/nguyengiavinh16/20261_Group2_BigDataStorage-Processing/blob/58935fae93bd3ba440434cd10f9cf6539046529a/batch/src/cg_batch/gold.py) để `baseline_volume_usd` và `volume_z` là null khi thiếu snapshot. Test xác nhận đúng các khóa bị ảnh hưởng và kiểm tra độc lập 594 bản ghi còn lại.

Ví dụ ở `GTO-BTC / ALL / 1604278920000000`, partition 1, offset 1344, Flink trả baseline 139,396185 USD và z-score −0,592972. Spark trả null ở cả hai cột.

Lượt kiểm thử riêng dùng cùng snapshot 00 UTC của ngày nền cho bốn giờ thiếu trên cả hai hệ thống. Lượt này sử dụng Redis riêng và chỉ kiểm tra công thức tính điểm. Không dùng dữ liệu thay thế này để chọn ngưỡng, chấm O6 hoặc kết luận về hiệu quả phát hiện. Test tích hợp đạt vì đã xác minh cả khác biệt dự kiến và kết quả khi dùng cùng baseline.

## Những điểm cần thống nhất với R4

| Điểm kiểm tra | Bằng chứng | Đề xuất |
|---|---|---|
| Mapping GVTBTC | [Bảng symbol R4](https://github.com/nguyengiavinh16/20261_Group2_BigDataStorage-Processing/blob/58935fae93bd3ba440434cd10f9cf6539046529a/contracts/reference/symbol_map.csv) có GTOBTC và thiếu GVTBTC. Silver trả `UNKNOWN_SYMBOL` cho 13.123 dòng GVT trên cả ba ngày, gồm ngày nền. | Nhờ R4 xác nhận mapping lịch sử trước khi kiểm tra trọn luồng Silver → Gold. |
| Phút quy đổi BTC | [Silver R4](https://github.com/nguyengiavinh16/20261_Group2_BigDataStorage-Processing/blob/58935fae93bd3ba440434cd10f9cf6539046529a/batch/src/cg_batch/silver.py) dùng giá đóng cửa cùng phút. R3 lấy phút trước. Cả 2.712 ID GTO khớp và các trường giao dịch gốc khớp, nhưng USD khác ở 2.712 lệnh. Áp riêng hàm quy đổi R4 lên GVT đã chuẩn hóa cho thấy 11.231/11.340 lệnh khác USD. | Chọn một quy ước chung để tránh dùng giá chưa đóng khi xử lý trực tuyến. |
| Baseline | R4 tính phút trống là 0 trên ngày có dữ liệu. DET-01 chỉ dùng phút có lệnh và biết USD. R4 ghi ngày hiệu lực D cho lịch sử trước D. R3 loại bản cùng ngày khi replay. | Chốt tập phút, ý nghĩa ngày hiệu lực và cách dùng EMA trước DET-03. |
| Hai sàn trùng thời gian và mã lệnh | Với mẫu Binance giá 100 và OKX giá 110, đảo thứ tự đầu vào làm hàm Python R4 đổi giá mở/đóng ALL từ 100/110 sang 110/100. R3 giữ 100/110. | Thống nhất khóa phụ theo sàn và mã sự kiện khi hòa. Đây là thử nghiệm tổng hợp riêng, hai ca lịch sử chỉ có Binance. |

## Phạm vi và cách kiểm tra lại

Đã lấy nguyên trạng mã nguồn từ nhánh `thai`, [PR #3](https://github.com/nguyengiavinh16/20261_Group2_BigDataStorage-Processing/pull/3) tại `58935fa`. Đã kiểm tra mã băm Git của bảy tệp tải về. Chạy [features_df](https://github.com/nguyengiavinh16/20261_Group2_BigDataStorage-Processing/blob/58935fae93bd3ba440434cd10f9cf6539046529a/batch/src/cg_batch/jobs/gold_symbol_features.py) thực tế bằng Spark 3.5.3 ở chế độ local, với PyFlink 1.20.5, Kafka 4.1.2, Redis 7.0.15 và Python 3.11 trên WSL. Không cần nguồn live hoặc trình replay R2. Không ghi Iceberg, không chạy toàn bộ DAG R4.

| Mã lượt | Topic giao dịch | Topic feature |
|---|---|---|
| `det01-gvt-btc-6522393df086` | P1 [11340, 22680) | P2 [1962, 3924) |
| `det01-gto-btc-4d546b1f2208` | P2 [5424, 8136) | P1 [1324, 1986) |
| `det01-gto-btc-f41149134603` | P2 [8136, 10848) | P1 [1986, 2648) |

P là partition, điểm cuối bị loại trừ. Các mã có tiền tố `det01` vì dùng lại trình phát DET-01. Cả ba lượt đều được tạo mới cho DET-02. Broker thử nghiệm đã dừng. Khi chạy lại, mã lượt và offset có thể thay đổi.

[Xem kết quả JSON](DET-02.results.json) · [Lệnh chạy](../README.md#det-02--flink-vs-spark-feature-parity) · [Bộ so sánh](../src/detector/parity.py) · [Test tích hợp](../tests/test_batch_parity.py) · [Kế hoạch R3](../NEXT_STEPS_R3.vi.html#parity)
