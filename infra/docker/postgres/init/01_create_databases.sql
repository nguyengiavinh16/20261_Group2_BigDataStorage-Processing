-- =============================================================================
-- FILE: infra/docker/postgres/init/01_create_databases.sql
-- THUỘC PHẦN: Người 1 – Hạ tầng
--
-- NÓ LÀM GÌ:
--   Postgres là một cơ sở dữ liệu dạng bảng. Trong dự án, một Postgres phục vụ
--   ba "khách hàng", mỗi khách một database riêng:
--     iceberg_catalog : "mục lục" của các bảng Iceberg (bảng nào, file nào)
--     airflow         : Airflow ghi lịch sử chạy DAG
--     mlflow          : MLflow ghi lịch sử train model
--   File này tạo ba database đó khi Postgres khởi động LẦN ĐẦU.
--
-- AI GỌI FILE NÀY:
--   Image postgres tự chạy mọi file .sql trong /docker-entrypoint-initdb.d
--   khi thư mục dữ liệu còn trống. docker-compose.yml đã gắn thư mục này vào.
--   Muốn chạy lại thì phải xóa volume: docker compose down -v
-- =============================================================================
CREATE DATABASE iceberg_catalog;
CREATE DATABASE airflow;
CREATE DATABASE mlflow;
