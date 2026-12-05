# =============================================================================
# FILE: infra/docker/mlflow/Dockerfile
# THUỘC PHẦN: Người 1 – Hạ tầng (phục vụ Người 5)
#
# NÓ LÀM GÌ:
#   Image cho MLflow server, "cuốn sổ ghi chép thí nghiệm" của phần ML. Mỗi lần
#   train model, MLflow ghi lại tham số, độ chính xác và lưu file model, để sau
#   này biết model nào tốt nhất và nạp đúng phiên bản đó vào Detector.
#
#   Image chính thức của MLflow thiếu thư viện kết nối Postgres (psycopg2) và
#   S3/MinIO (boto3), nên ta cài thêm ở đây.
# =============================================================================
FROM python:3.11-slim
RUN pip install --no-cache-dir "mlflow==2.17.2" "psycopg2-binary>=2.9" "boto3>=1.35"
EXPOSE 5000
