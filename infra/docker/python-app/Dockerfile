# =============================================================================
# FILE: infra/docker/python-app/Dockerfile
# THUỘC PHẦN: Người 1 – Hạ tầng
#
# NÓ LÀM GÌ:
#   "Công thức nấu" một image Docker chứa Python và toàn bộ code của nhóm.
#   Image này dùng chung cho: các collector, normalizer/detector bản local,
#   alert sink và API. Mỗi service chỉ khác nhau ở lệnh chạy (command) trong
#   docker-compose.yml hoặc trong manifest K8s.
#
#   Một image giống một chiếc USB cài sẵn mọi thứ: cắm vào máy nào (laptop,
#   VM, K8s) cũng chạy giống hệt nhau.
#
# CÁCH BUILD:
#   docker build -f infra/docker/python-app/Dockerfile -t cryptoguard/app:dev .
#   (dấu chấm cuối là "thư mục gốc repo", phải chạy lệnh từ đó)
#
# BUILD ARG:
#   REQUIREMENTS  file requirements cần cài (mặc định requirements/app.txt)
# =============================================================================
FROM python:3.11-slim

# Không tạo file .pyc, in log ngay lập tức (không giữ trong bộ đệm).
ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PYTHONPATH=/app

WORKDIR /app

# libgomp1 cần cho xgboost/scikit-learn (tính toán song song).
RUN apt-get update && apt-get install -y --no-install-recommends libgomp1 curl \
    && rm -rf /var/lib/apt/lists/*

# Cài thư viện TRƯỚC khi copy code: Docker sẽ nhớ (cache) bước này, lần sau
# sửa code mà không sửa requirements thì build rất nhanh.
ARG REQUIREMENTS=requirements/app.txt
COPY requirements/ requirements/
RUN pip install -r ${REQUIREMENTS}

# Copy code (các file thừa đã bị loại bởi .dockerignore).
COPY common/ common/
COPY config/ config/
COPY scripts/ scripts/
COPY ingest/ ingest/
COPY streaming/ streaming/
COPY serving/ serving/
COPY ml/ ml/

# Chạy bằng user thường thay vì root cho an toàn.
RUN useradd --create-home --uid 1000 app
USER app

EXPOSE 8000 9100
CMD ["python", "-c", "print('Hãy chỉ định command, ví dụ: python -m ingest.collectors.binance')"]
