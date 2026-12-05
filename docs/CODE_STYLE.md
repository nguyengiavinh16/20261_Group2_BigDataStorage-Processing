# Quy ước viết code của CryptoGuard

Tài liệu này áp dụng cho **mọi file** trong repo. Mục tiêu là một học sinh cấp 3
mở bất kỳ file nào ra cũng hiểu file đó dùng để làm gì trước khi đọc code.

## 1. Mỗi file phải mở đầu bằng một "khối giới thiệu"

Khối giới thiệu viết bằng **tiếng Việt**, gồm các mục sau (mục nào không áp dụng thì bỏ):

| Mục | Nội dung |
|---|---|
| `FILE` | Đường dẫn file tính từ gốc repo |
| `THUỘC PHẦN` | Mảng nào trong dự án (ví dụ: "Người 2 – Thu thập dữ liệu") |
| `NÓ LÀM GÌ` | Giải thích bằng lời thường, có thể dùng ví dụ đời sống |
| `VÌ SAO CẦN` | Nếu không có file này thì chuyện gì xảy ra |
| `ĐẦU VÀO / ĐẦU RA` | Dữ liệu đi vào từ đâu, đi ra chỗ nào |
| `CÁCH CHẠY` | Lệnh để chạy hoặc ai gọi tới file này |
| `THUẬT NGỮ` | Giải thích các từ chuyên môn xuất hiện trong file |

### Python

```python
"""
FILE: ingest/collectors/binance.py
THUỘC PHẦN: Người 2 – Thu thập dữ liệu real-time

NÓ LÀM GÌ:
    Hãy tưởng tượng sàn Binance là một cái loa phát thanh liên tục đọc to
    "vừa có người mua 5 triệu PEPE với giá 0.00002011". File này là cái
    radio: nó bắt sóng loa đó và ghi từng câu vào sổ (Kafka).
...
"""
```

### YAML / Shell / Dockerfile / SQL

Dùng ký tự comment của ngôn ngữ đó (`#` hoặc `--`), nhưng giữ nguyên các mục như trên.

### JSON

JSON không cho phép comment. Đặt một file `README.md` cạnh nó, hoặc dùng khóa
`"_comment"` ở đầu nếu chương trình đọc file bỏ qua được khóa lạ.

## 2. Comment bên trong code

- Comment trả lời câu hỏi **"vì sao"**, không lặp lại code đang làm gì.
- Các chỗ "bẫy" (ví dụ Binance `m=true` nghĩa là taker **bán**) phải có comment cảnh báo.

## 3. Cách chạy code Python

- Luôn chạy từ **thư mục gốc repo** bằng `python -m <module>`, ví dụ
  `python -m ingest.collectors.binance`. Nhờ vậy package `common` luôn import được.
- Cấu hình đọc từ biến môi trường (xem `.env.example`), không hard-code mật khẩu.
- Dùng `common.config.settings` để lấy cấu hình, `common.topics` để lấy tên topic,
  `common.schemas` để tạo/kiểm tra bản ghi. **Không** tự đặt tên topic hay tên trường mới
  mà không cập nhật `docs/data_contracts.md`.

## 4. Test

- Logic thuần (adapter, rule, tính toán) phải tách khỏi phần kết nối (Kafka, Flink, Spark)
  để có thể test bằng `pytest` mà không cần chạy hạ tầng.
- Test đặt trong thư mục `tests/` của từng mảng, ví dụ `streaming/tests/`.
