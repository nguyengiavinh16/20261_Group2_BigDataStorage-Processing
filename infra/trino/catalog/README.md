# Trino Iceberg Catalog (`lake`)

File `lake.properties` kết nối Trino 463 với Iceberg JDBC Catalog trên PostgreSQL (`iceberg_catalog`) và dữ liệu Parquet trên MinIO (`s3://warehouse/`).

Chạy thử:
```bash
docker compose --profile trino up -d
docker compose exec trino trino --catalog lake --schema gold --execute "SHOW TABLES"
```
