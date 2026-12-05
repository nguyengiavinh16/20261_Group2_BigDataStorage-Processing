<!--
FILE: ingest/kafka_connect/README.md
THUỘC PHẦN: Người 2 – Sao lưu luồng nóng xuống kho Bronze (Kafka -> MinIO)

NÓ LÀM GÌ:
    Giải thích chi tiết file cấu hình `s3_sink.json` (vì định dạng JSON chuẩn không
    cho phép viết chú thích `#` hay `//` bên trong) và hướng dẫn khi nào dùng Kafka
    Connect chuẩn, khi nào dùng chương trình Python `bronze_sink.py`.

VÌ SAO CẦN:
    Theo quy ước `docs/CODE_STYLE.md`, mọi file JSON đều phải có tài liệu đi kèm
    để bất kỳ ai mở thư mục ra cũng hiểu từng khóa cấu hình làm nhiệm vụ gì.

ĐẦU VÀO / ĐẦU RA:
    - Đầu vào: các bản tin JSON trên `raw.trades.*` và `canonical.trades`.
    - Đầu ra : file `.jsonl` trên MinIO bucket `bronze` theo cấu trúc phân vùng giờ
               `s3://bronze/kafka/{topic}/date=YYYY-MM-DD/hour=HH/...`.

CÁCH CHẠY:
    Xem mục 3 và mục 4 bên dưới.

THUẬT NGỮ:
    Kafka Connect       = khung phần mềm Java chuyên chép dữ liệu giữa Kafka và kho ngoài mà không cần viết code.
    TimeBasedPartitioner= bộ chia thư mục tự động theo ngày/giờ (`date=.../hour=...`) để Spark chỉ cần quét đúng giờ cần tìm.
-->

# Lưu trữ luồng Kafka xuống tầng Bronze (`s3_sink.json` & `bronze_sink.py`)

## 1. Bức tranh dễ hiểu

Hãy tưởng tượng Kafka là **băng chuyền siêu thị** chỉ giữ hàng hóa trong 7 ngày rồi tự xóa để nhường chỗ cho hàng mới. Muốn cuối tháng kiểm kê lại hoặc huấn luyện mô hình Machine Learning, chúng ta cần một nhân viên đứng cuối băng chuyền, gom từng rổ 5.000 món hàng (hoặc cứ mỗi 60 giây gom một lần) đóng thành thùng `.jsonl` rồi xếp ngay ngắn lên kệ kho **MinIO (bucket `bronze`)** theo từng ngăn `ngày / giờ`.

Thư mục này cung cấp **2 cách** để làm công việc đó với cùng một kết quả đầu ra theo đúng `docs/data_contracts.md` mục 10:

```text
s3://bronze/kafka/{topic}/date=YYYY-MM-DD/hour=HH/{file}.jsonl
```

1. **`s3_sink.json` (Kafka Connect S3 Sink – chuẩn Production / K8s Strimzi KafkaConnect)**: dành cho cụm Kubernetes khi chạy Kafka Connect worker có cài plugin Confluent/Aiven S3 Sink.
2. **`bronze_sink.py` (Python + `confluent-kafka` + `boto3` – gọn nhẹ cho máy cá nhân)**: không tốn thêm hàng GB RAM cho máy ảo Java của Kafka Connect, chạy ngay bằng `.venv` hoặc container `cryptoguard/app:dev`.

---

## 2. Giải thích từng dòng trong `s3_sink.json`

| Khóa cấu hình | Giá trị | Giải thích bằng lời thường |
|---|---|---|
| `connector.class` | `...S3SinkConnector` | Tên plugin đầu xả chuẩn S3 của Confluent (tương thích hoàn toàn với MinIO). |
| `tasks.max` | `"2"` | Chạy tối đa 2 luồng chép song song để chia tải các partition. |
| `topics` | `raw.trades.*, canonical.trades` | Lưu cả dữ liệu thô gốc từ 4 sàn lẫn dữ liệu sạch đã chuẩn hóa. |
| `s3.bucket.name` + `topics.dir` | `"bronze"` + `"kafka"` | Ghi vào bucket `bronze`, bên trong thư mục con `kafka/` -> `bronze/kafka/...`. |
| `store.url` | `"http://minio:9000"` | Địa chỉ máy chủ MinIO nội bộ (đổi thành `http://cryptoguard-minio:9000` trên K8s). |
| `s3.path.style.access.enabled` | `"true"` | **Bẫy MinIO**: AWS S3 thật dùng kiểu `bronze.s3.amazonaws.com`, còn MinIO bắt buộc dùng kiểu `http://minio:9000/bronze/...`. Quên bật dòng này sẽ lỗi kết nối DNS! |
| `format.class` | `...JsonFormat` | Xuất ra định dạng **JSON Lines** (mỗi dòng 1 bản ghi JSON UTF-8, không bọc thêm schema rườm rà). |
| `value.converter.schemas.enable` | `"false"` | Báo cho Connect biết message JSON của nhóm là JSON thuần, không có trường `"schema"` bọc ngoài. |
| `partitioner.class` + `path.format` | `TimeBasedPartitioner` + `'date'=YYYY-MM-dd/'hour'=HH` | Tự động chia thư mục theo `date=2026-11-16/hour=07` tính theo giờ quốc tế `UTC`. |
| `flush.size` / `rotate.interval.ms` | `"5000"` / `"60000"` | Đủ 5.000 bản ghi **hoặc** quá 60 giây là đóng gói tải lên MinIO ngay, không để dữ liệu nằm chờ lâu. |

---

## 3. Cách chạy bản Python gọn nhẹ (`bronze_sink.py`) trên máy cá nhân / Docker

Từ thư mục gốc repo (khi Kafka và MinIO đang chạy):

```powershell
# Chạy liên tục (mặc định đóng gói mỗi 5000 bản ghi hoặc mỗi 30 giây):
.\.venv\Scripts\python -m ingest.kafka_connect.bronze_sink

# Đọc lại từ đầu các topic và xuất thử nhanh mỗi 500 bản ghi / 10 giây:
.\.venv\Scripts\python -m ingest.kafka_connect.bronze_sink --from-beginning --batch-size 500 --flush-interval-seconds 10
```

Kiểm tra các file đã xuất hiện trên MinIO Console tại `http://localhost:9001` (đăng nhập `minioadmin` / `minioadmin123` -> bucket `bronze` -> `kafka/`).

---

## 4. Cách đăng ký `s3_sink.json` vào Kafka Connect REST API (trên K8s / Connect Cluster)

Khi cụm Kafka Connect đang lắng nghe ở cổng `8083`:

```powershell
Invoke-RestMethod -Method Post `
  -Uri "http://localhost:8083/connectors" `
  -ContentType "application/json" `
  -InFile "ingest/kafka_connect/s3_sink.json"
```
