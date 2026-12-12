# DET-03 · So sánh baseline trên GVT và GTO

**12/12/2026 · R3 · Đề xuất giữ cách tính hiện tại và EMA dự phòng.** Cả ba cách phát hiện GVT sau 60 giây theo thời gian sự kiện, bỏ sót GTO và không phát cảnh báo pump trên hai ngày đối chứng. Chưa có bằng chứng để đổi ngưỡng hoặc cách tính mặc định.

## Kết quả trên Binance

| Cặp | Phương án | Nền tại nhãn (USD) | Z tại nhãn | Phút có z ≥ 5 | Pump / dump | Pump ngày đối chứng |
|---|---|---:|---:|---:|---:|---:|
| GVT | A · Phút có lệnh | 212,15 | 233,76 | 95 | 1 / 1 | 0 |
| GVT | B · Thêm phút trống | 49,50 | 435,50 | 179 | 1 / 1 | 0 |
| GVT | C · Chỉ EMA | 720,16 | 100,98 | 31 | 1 / 1 | 0 |
| GTO | A · Phút có lệnh | 41,75 | 261,19 | 48 | 0 / 0 | 0 |
| GTO | B · Thêm phút trống | 6,26 | 609,51 | 91 | 0 / 0 | 0 |
| GTO | C · Chỉ EMA | 2.094,50 | 4,80 | 15 | 0 / 0 | 0 |

Số phút vượt ngưỡng tính trên ngày đối chứng và ngày sự kiện, chỉ tính Binance. Đó là số lần thỏa điều kiện khối lượng. Để phát cảnh báo, pump-v1 còn yêu cầu giá tăng ít nhất 15%, tỷ lệ mua chủ động từ 75% và ít nhất 20 lệnh.

Ở phút công bố, GTO có 119 lệnh nhưng giá chỉ tăng 5,41% và tỷ lệ mua là 73,77%. A và B đều vượt ngưỡng z. C còn thiếu điều kiện z. Đổi baseline riêng lẻ không khắc phục được ca này. Phương án B làm số phút vượt ngưỡng tăng từ 143 lên 270 trên hai cặp, trong khi số vụ phát hiện giữ nguyên.

## Truy vết 68 bản ghi GTO từ DET-02

68 bản ghi gồm 34 phút, mỗi phút có một dòng Binance và một dòng ALL. Mỗi giờ dưới đây gộp các dòng cùng giờ UTC trên cả hai ngày phát lại.

| Giờ UTC | Phút có lệnh trong ngày nền | Số bản ghi | A | B | C |
|---|---:|---:|---|---|---|
| 01 | 1 | 14 | EMA | Nền giờ | EMA |
| 02 | 1 | 22 | EMA | Nền giờ | EMA |
| 08 | 1 | 8 | EMA | Nền giờ | EMA |
| 10 | 0 | 24 | EMA | EMA | EMA |

Ở ba giờ đầu, B chỉ có một phút giao dịch và 59 phút được điền 0. Như vậy 44 bản ghi có nền giờ theo B, nhưng số phút có giao dịch thực không tăng. Giờ 10 có trung bình bằng 0, không thể tính z-score từ nền giờ. R3 tiếp tục dùng EMA cho 24 bản ghi. Giờ công bố GTO là 16 UTC, nằm ngoài nhóm này.

## Phạm vi phép thử

- Dùng 14.052 giao dịch đã lưu từ DET-01. GVT có ngày nền 15/09/2020, đối chứng 16/09, sự kiện 17/09. GTO dùng 01–03/11/2020 theo cùng thứ tự. Giữ giá BTCUSDT của phút trước và cùng cấu hình rule. Không tải thêm dữ liệu.
- A dùng phút có giao dịch và đủ USD, tối thiểu hai mẫu. B tính phút trống là 0 trên ngày đã có dữ liệu và loại phút có giao dịch thiếu USD. C không có snapshot. A và B cũng chuyển sang EMA nếu không có nền hợp lệ.
- EMA dùng α = 0,2, chỉ lấy cửa sổ trước đó. Mỗi lượt bắt đầu lại từ ngày đối chứng và tiếp tục sang ngày sự kiện. Với C, năm phút đầu có dữ liệu trên mỗi nhánh chưa đủ mẫu, z là null và không phát cảnh báo.
- Đã chạy trình replay Python và đối chiếu lại toàn bộ 7.872 bản ghi của ba phương án với Redis local riêng. Đã so 94 snapshot có trung bình dương của B với [hàm Gold R4 tại 58935fa](https://github.com/nguyengiavinh16/20261_Group2_BigDataStorage-Processing/blob/58935fae93bd3ba440434cd10f9cf6539046529a/batch/src/cg_batch/gold.py) trên cùng ngày nền, số mẫu khớp và sai số trung bình, độ lệch chuẩn dưới 10⁻⁹.
- B chỉ mô phỏng cách tính phút trống của R4. Để so công bằng, cả A và B dùng một ngày nền cố định, ghi ngày lấy mẫu như DET-01. Chưa kiểm tra luồng xuất Redis từ batch, quy ước ngày hiệu lực D, Spark/Flink cho cả ba cách hoặc chất lượng O6 trên tập độc lập.

**Việc cần chốt với R4.** Phân biệt phút thị trường im lặng với khoảng thiếu dữ liệu, thống nhất số phút có giao dịch tối thiểu, ngày hiệu lực, cách ghi nhận EMA và xử lý giờ trung bình bằng 0. Giữ nguyên kiểm tra thời gian hiện có để tránh dùng dữ liệu tương lai.

[Kết quả JSON và SHA-256](DET-03.results.json) · [Mã so sánh](../src/detector/baseline_comparison.py) · [Kế hoạch R3](../NEXT_STEPS_R3.vi.html#parity)
