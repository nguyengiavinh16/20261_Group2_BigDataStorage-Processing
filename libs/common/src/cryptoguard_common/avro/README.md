# Thư mục `common/avro/`

Chứa schema Avro của các bản ghi chính. Nội dung phải luôn khớp với
[`common/schemas.py`](../schemas.py) và [`docs/data_contracts.md`](../../docs/data_contracts.md).

**Avro là gì?** Là một cách mô tả và nén bản ghi thành dạng nhị phân, nhỏ hơn JSON.
Avro thường đi cùng **Schema Registry**, một "thư viện mẫu đơn" lưu các phiên bản schema.
Nhờ đó Kafka có thể từ chối message sai mẫu ngay từ đầu.

**Ở MVP** nhóm gửi JSON cho dễ debug (đọc được bằng mắt trên Kafka UI), nên các file này
chủ yếu đóng vai trò tài liệu. Khi muốn nâng cấp:

1. Bật service `schema-registry` trong `docker-compose.yml` (profile `registry`).
2. Đăng ký schema:
   ```bash
   python -m scripts.register_schemas
   ```
3. Đổi producer/consumer sang `confluent_kafka.schema_registry.avro.AvroSerializer`.
