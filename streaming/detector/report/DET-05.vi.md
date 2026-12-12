# DET-05 · So sánh ngưỡng pump và dump trên GVT và GTO

**12/12/2026 · R3 · Đề xuất kiểm tra E-10 trên tập độc lập.** Với giá tăng từ 5% và tỷ lệ mua chủ động từ 70%, phương án E phát hiện cả hai vụ. Giữ ngưỡng dump ở −10% khi đánh giá tiếp để đo riêng tác động của thay đổi phía pump. Cấu hình dùng chung vẫn là A-10.

## Vì sao GTO bị bỏ sót

| Cặp trên Binance | Giờ công bố UTC | Thay đổi giá 1 phút | Mua chủ động | Z khối lượng | Số lệnh |
|---|---|---:|---:|---:|---:|
| GVT-BTC | 17/09/2020 17:59 | +27,48% | 81,84% | 233,76 | 526 |
| GTO-BTC | 03/11/2020 16:00 | +5,41% | 73,77% | 261,19 | 119 |

Cả hai cùng vượt điều kiện z ≥ 5 và ≥ 20 lệnh. GTO thiếu đồng thời hai điều kiện của `pump-v1`. C hạ mức tăng giá đủ thấp nhưng vẫn đòi 75% mua chủ động. D hạ tỷ lệ mua nhưng vẫn đòi giá tăng 15%. E đổi thêm đúng một trường so với C và bắt được GTO. Độ chênh chỉ 0,41 điểm phần trăm so với ngưỡng giá mới, nên cần thử trên vụ khác.

## 15 tổ hợp trên cùng đầu vào

Mỗi ô trong ba cột cuối là **số cảnh báo dump trên Binance**. Ngưỡng dump áp dụng cho biến động giá một phút khi còn case pump. Thay ngưỡng dump trong từng hàng không làm thay đổi kết quả ghép nhãn pump.

| Pump | Giá tăng tối thiểu | Mua tối thiểu | Recall | Precision | Dump ≤ −5% | Dump ≤ −10% | Dump ≤ −15% |
|---|---:|---:|---:|---:|---:|---:|---:|
| A · gốc | 15% | 75% | 1/2 | 1/1 | 1 | 1 | 1 |
| B · từ A | 10% | 75% | 1/2 | 1/1 | 1 | 1 | 1 |
| C · từ A | 5% | 75% | 1/2 | 1/1 | 1 | 1 | 1 |
| D · từ A | 15% | 70% | 1/2 | 1/1 | 1 | 1 | 1 |
| **E · từ C** | **5%** | **70%** | **2/2** | **2/2** | **2** | **1** | **1** |

- **GVT** có pump lúc 17:59 và giảm 16,36% ở cửa sổ 18:00. Cả ba ngưỡng đều phát dump. Điểm rủi ro dump lần lượt là 1,0000 (critical), 0,9089 (critical) và 0,7726 (high). Giảm ngưỡng giá pump từ 15% xuống 10% hoặc 5% cũng làm điểm pump tăng từ 0,9255 lên 0,9395. Cùng một biến động có thể nhận điểm khác nhau khi đổi ngưỡng.
- **GTO** có pump lúc 16:00 với điểm 0,8360 (high) ở E. Lúc 16:17 giá giảm 5,13% trong một phút. Chỉ E-5 ghi nhận dump với điểm 0,7564 (high). A đến D chưa mở case GTO. Không có nhãn dump độc lập để kết luận E-5 chính xác hơn.
- **Ghép case** giữ nguyên `GVT-BTC:binance:1600365540000000` và `GTO-BTC:binance:1604419200000000` giữa pump và dump tương ứng. Cửa sổ gộp case là 30 phút.

## Cách đo và giới hạn

Dùng lại kho DET-01 đã kiểm tra mã băm. GVT dùng ngày 15/09/2020 làm nền, 16/09 làm đối chứng và 17/09 làm ngày sự kiện. GTO lần lượt dùng 01, 02 và 03/11/2020. Chỉ phát lại ngày đối chứng và ngày sự kiện. Tổng 14.052 giao dịch tạo 2.624 bản ghi feature ở hai nhánh Binance và ALL. Giữ [baseline DET-03](DET-03.vi.md) theo phút có giao dịch, dùng EMA cho 68 bản ghi GTO thiếu snapshot. Mỗi phương án khởi tạo lại trạng thái case.

Theo [hàm đánh giá của R5](../../../ml/src/cg_ml/evaluation/metrics.py), chỉ chấm `PUMP_SUSPECTED` có đầu cửa sổ trong khoảng từ −10 đến +30 phút, tính cả hai biên. Lọc riêng Binance để tránh đếm thêm ALL. Hai thông báo GVT 17:59 và 18:00 tính một vụ tại 17:59. Recall tính theo vụ, precision tính theo cảnh báo. Trung vị độ trễ của các vụ khớp là **60 giây** từ nhãn tới cuối cửa sổ sớm nhất. Đây là thời gian sự kiện. Chưa đo p95 live của R2.

Mọi tổ hợp đều có **0 pump trong hai ngày đối chứng, mỗi ngày một cặp**. Hai vụ đã dùng để chọn ngưỡng. Chưa thể xác nhận mục tiêu O6 về recall ≥ 60%, trung vị ≤ 3 phút và ≤ 5 cảnh báo sai/ngày/10 cặp trên dữ liệu độc lập.

## Đối chiếu Kafka và Flink local

Sáu lượt phát không điều tiết qua Kafka, Redis replay và PyFlink đều khớp Python về số lượng và nội dung nghiệp vụ của từng feature, cảnh báo, lý do và case. Bỏ qua ID ngẫu nhiên và thời điểm xử lý khi so khớp. Snapshot ngoại tuyến tương ứng với dữ liệu đã nạp vào Redis. Mỗi lượt GVT có 11.340 giao dịch và 1.962 feature, mỗi lượt GTO có 2.712 giao dịch và 662 feature.

| Ngưỡng | Mã lượt GVT | Mã lượt GTO | Cảnh báo Kafka GVT / GTO |
|---|---|---|---:|
| A-10 | `det01-gvt-btc-4dc0e7cd708b` | `det01-gto-btc-3c99097d373b` | 4 / 0 |
| E-10 | `det01-gvt-btc-2220c55a9346` | `det01-gto-btc-bc85313e189f` | 4 / 2 |
| E-5 | `det01-gvt-btc-2bf36b9c45fb` | `det01-gto-btc-fc8ca5ff7071` | 4 / 4 |

Số cảnh báo Kafka gồm pump và dump ở cả Binance lẫn ALL. Chỉ ba tổ hợp trên được chạy qua Flink. Mười hai tổ hợp còn lại được so sánh ngoại tuyến. Chưa thử qua MongoDB hay dashboard R5.

## Tái hiện và bước tiếp theo

- [Lệnh chạy](../README.md#det-05--compare-pump-and-dump-thresholds) · [Ngưỡng và quan hệ giữa các phương án](../demo/thresholds.yaml) · [Biểu đồ DET-01 ở ngưỡng gốc](../demo/replay-local.html)
- [Kết quả 15 tổ hợp, nguồn và SHA-256](DET-05.results.json) · [Offset từng partition và cảnh báo Kafka](DET-05.flink.json)
- Giữ nguyên A-10 làm đối chứng và cố định E-10 trước khi đánh giá độc lập. Đề nghị R4 và R5 chốt cách tính baseline, điều kiện nhận nhãn cặp BTC, các vụ chưa dùng và ngày đối chứng đủ 10 cặp. Chỉ đưa E-5 vào so sánh chất lượng dump khi có tiêu chí chấm pha giảm.
