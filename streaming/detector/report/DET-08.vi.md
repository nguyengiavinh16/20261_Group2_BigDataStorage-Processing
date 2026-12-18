# DET-08 · Dòng tiền rủi ro vào ví sàn

**R3 · 12/12/2026 · Đã kiểm tra ngoại tuyến bằng Python và PyFlink local.** Tín hiệu có thể bổ sung bằng chứng cho một cảnh báo pump đã có. Dòng tiền vào sàn không xác định ví đã mua tài sản nào. Chức năng này vẫn tắt trong job live và replay.

## So sánh trên cùng một case

Hai lượt dùng cùng cửa sổ ABC-USDT trên Binance và cùng mã `ABC-USDT:binance:1794812400000000`. [Xem hai Alert v1 và lịch sử giao dịch](DET-08.results.json).

| Kết quả | Tắt tín hiệu | Bật mô phỏng |
|---|---|---|
| Điểm rủi ro | 0,86 | 0,91 |
| Mức cảnh báo | high | critical |
| Phiên bản | pump-v1 | pump-v2-inflow-sim |
| Lý do | 3 lý do thị trường | Giữ cả 3 và thêm `RISKY_INFLOW_TO_EXCHANGE` |
| Dòng tiền ghi trong lý do | Không có | 25.000 USD, ngưỡng 20.000 USD |
| Nguồn baseline | redis giả lập | redis giả lập |

Để kiểm tra việc đổi mức cảnh báo, bản sao của feature mẫu dùng z-score 5,6 và tỷ lệ mua chủ động 0,80. Case và nguồn baseline được giữ nguyên. Tín hiệu chỉ cộng một lần, điểm cuối tối đa 1. Các ngưỡng này phục vụ kiểm thử, chưa được hiệu chỉnh trên dữ liệu thật.

## Dữ liệu biết được khi quyết định

Mốc thời gian dưới đây tính theo UTC ngày 16/11/2026. Cửa sổ nhận giao dịch từ 06:51 đến trước 07:01 theo `block_ts_us`. Tại 07:01:05,2, bộ xử lý chỉ dùng các bản đã nhận và thông tin ví đã có. Mẫu ví gốc có điểm 0,62 nhưng được tính lúc 11:53:20, nên bị loại với lý do `future_wallet`.

Ca dương dùng bản sao có thời điểm tính 06:56:50. Ví nhận được gán cho Binance trong bộ nhớ. Giả định thử nghiệm là điểm ví từ 0,60, tuổi dữ liệu tối đa 2 ngày UTC, tổng từ 20.000 USD trong 10 phút và mức cộng 0,05.

| Bản nhận cùng `event_id` | Tổng theo sàn sau khi nhận | Kết quả |
|---|---:|---|
| pending | 0 USD | Chưa đủ xác nhận |
| confirmed | 25.000 USD | Lưu sàn và giá trị gốc |
| confirmed lặp | 25.000 USD | Không cộng thêm |
| retracted | 0 USD | Trừ theo đóng góp đã lưu |
| retracted lặp | 0 USD | Không trừ thêm |

Hai lần thu hồi đến sau quyết định đầu tiên lần lượt 1 và 2 giây. Cảnh báo đã phát giữ nguyên. Tại 07:02:05,2, tổng còn 0 USD dù giao dịch gốc vẫn nằm trong khoảng 10 phút.

## Kết quả kiểm thử

`make lint test` đạt trên Python 3.11.18 với 221 test mặc định, trong đó có 52 test DET-08. Trong 12 test tích hợp được tách khỏi lượt mặc định, đã chạy riêng 3 test PyFlink liên quan đến dòng tiền và vòng đời case. Cả 3 đều đạt.

- Luồng thử dùng 11 bản chuyển tiền và 6 feature, tạo 5 cảnh báo hợp lệ. Hai pump cùng sàn Binance nhận cùng tín hiệu. OKX, ALL và replay giữ điểm gốc. Cặp không đủ điều kiện pump không phát cảnh báo.
- Bài phục hồi dùng job riêng với parallelism 1 và checkpoint mỗi giây trên đĩa tạm. Trước lỗi giả lập, hai giao dịch đóng góp 25.000 và 10.000 USD. Lượt chạy ghi nhận `chk-8`, job tiếp tục từ bản thứ 9. Sau phục hồi, gửi lặp giao dịch đầu và thu hồi giao dịch thứ hai hai lần. Tổng cuối là 25.000 USD.
- Các ca biên gồm hai đầu cửa sổ, thu hồi trước xác nhận, Redis timeout, ví sai hoặc quá cũ, thiếu giá USD và tắt tín hiệu. Bộ đếm phân loại từng kết quả theo `status`.

## Chạy lại từ thư mục gốc

```bash
export PYTHONPATH=libs/common/src:streaming/detector/src
python -m detector.inflow_simulation
pytest -q streaming/detector/tests/test_onchain.py streaming/detector/tests/test_wallet_lookup.py
pytest -q -s -m integration streaming/detector/tests/test_onchain.py streaming/detector/tests/test_cases.py
```

## Phạm vi còn mở

Mỗi lượt mô phỏng đóng một cửa sổ trên dữ liệu hữu hạn. Chưa nối Kafka ETH, Redis thật hoặc sửa cấu hình dùng chung. Chưa đo độ trễ live và chưa thử thay TaskManager trên kind với MinIO.

- **R2** cần cung cấp mẫu ING-10/11 để đối chiếu thời điểm xác nhận, giá USD và chuỗi thu hồi thực tế.
- **R4** cần xác nhận hai khóa ví, ngày dữ liệu và thời điểm cập nhật. Ngưỡng 0,1 để xuất Redis khác với ngưỡng thử 0,60.
- **R5** cần thống nhất mức cộng, cách hiển thị lý do cấp sàn và chính sách khi thu hồi đến sau cảnh báo. Nhóm cần chốt thời gian giữ trạng thái và ngưỡng trước khi bật live.
