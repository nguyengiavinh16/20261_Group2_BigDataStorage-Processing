# =============================================================================
# FILE: infra/docker/spark/Dockerfile
# THUỘC PHẦN: Người 4 – Batch, Lakehouse & Graph
#
# NÓ LÀM GÌ:
#   "Công thức đóng gói" container Apache Spark 3.5.3 kèm sẵn Python, các gói
#   .jar kết nối hồ dữ liệu (Iceberg, MinIO S3, Postgres JDBC, GraphFrames) và
#   toàn bộ code batch của dự án.
#
#   Hãy hình dung Spark gốc giống một chiếc đầu máy xe lửa rất khỏe nhưng chưa
#   có toa hàng hay khớp nối. Dockerfile này gắn sẵn:
#     1. Khớp nối Iceberg + Postgres JDBC (để quản lý sổ mục lục bảng `lake`).
#     2. Khớp nối S3/S3A (để đọc file thô ở tầng Bronze và ghi bảng Silver/Gold
#        vào tầng Warehouse trên MinIO).
#     3. Khớp nối GraphFrames (để truy vết dòng tiền bẩn qua mạng lưới ví).
#
# VÌ SAO CẦN:
#   Nếu dùng `--packages` lúc chạy `spark-submit`, mỗi lần chạy job Spark lại
#   phải tải hàng trăm MB file .jar từ Maven về, vừa chậm vừa dễ lỗi mạng khi
#   demo. Nướng sẵn (bake) các file .jar vào image giúp container chạy được
#   ngay lập tức kể cả khi mất Internet.
#
# ĐẦU VÀO / ĐẦU RA:
#   - Đầu vào: Image gốc `apache/spark:3.5.3-python3`, `requirements/batch.txt`,
#     và thư mục `common/`, `config/`, `batch/`.
#   - Đầu ra: Image `cryptoguard/spark:dev` dùng cho `docker-compose.yml`
#     (service `spark`) và Spark Kubernetes Operator (`batch/spark/k8s/`).
#
# CÁCH CHẠY:
#   docker build -f infra/docker/spark/Dockerfile -t cryptoguard/spark:dev .
#   docker compose --profile spark up -d --build
#   docker compose exec spark /opt/spark/bin/spark-submit /opt/cryptoguard/batch/spark/jobs/ref_tables.py
#
# THUẬT NGỮ:
#   - Bronze / Silver / Gold: mô hình 3 tầng dữ liệu (Medallion Architecture):
#       * Bronze (Đồng): dữ liệu thô nguyên bản (zip, XML, JSON, Parquet gốc).
#       * Silver (Bạc): dữ liệu đã làm sạch, đổi đơn vị chuẩn, khử trùng lặp.
#       * Gold (Vàng): dữ liệu đã tổng hợp thành chỉ số kinh doanh/feature/graph.
#   - Iceberg: định dạng bảng hiện đại trên kho file S3/MinIO, cho phép cập nhật,
#     ghi đè từng ngày (partition overwrite) và xem lại lịch sử bảng (time travel)
#     an toàn như cơ sở dữ liệu thật.
#   - GraphFrames: thư viện xử lý đồ thị (đỉnh = ví, cạnh = giao dịch) trên Spark,
#     dùng để tính lan truyền vết bẩn (taint) và độ quan trọng của ví (PageRank).
# =============================================================================
FROM apache/spark:3.5.3-python3

USER root

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    SPARK_HOME=/opt/spark \
    PATH="/opt/spark/bin:/opt/spark/sbin:${PATH}"

# Cài curl/ca-certificates để tải các gói .jar từ kho Maven chính thức.
RUN apt-get update && apt-get install -y --no-install-recommends \
        curl \
        ca-certificates \
    && rm -rf /var/lib/apt/lists/*

# Tải sẵn toàn bộ .jar cần cho Iceberg 1.6.1, S3FileIO, Hadoop S3A, Postgres JDBC và GraphFrames.
ARG ICEBERG_VERSION=1.6.1
ARG HADOOP_AWS_VERSION=3.3.4
ARG AWS_SDK_V1_VERSION=1.12.262
ARG PG_JDBC_VERSION=42.7.4
ARG GRAPHFRAMES_VERSION=0.8.4-spark3.5-s_2.12

RUN set -eux; \
    cd /opt/spark/jars; \
    curl -fSL -O "https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-spark-runtime-3.5_2.12/${ICEBERG_VERSION}/iceberg-spark-runtime-3.5_2.12-${ICEBERG_VERSION}.jar"; \
    curl -fSL -O "https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-aws-bundle/${ICEBERG_VERSION}/iceberg-aws-bundle-${ICEBERG_VERSION}.jar"; \
    curl -fSL -O "https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/${HADOOP_AWS_VERSION}/hadoop-aws-${HADOOP_AWS_VERSION}.jar"; \
    curl -fSL -O "https://repo1.maven.org/maven2/com/amazonaws/aws-java-sdk-bundle/${AWS_SDK_V1_VERSION}/aws-java-sdk-bundle-${AWS_SDK_V1_VERSION}.jar"; \
    curl -fSL -O "https://repo1.maven.org/maven2/org/postgresql/postgresql/${PG_JDBC_VERSION}/postgresql-${PG_JDBC_VERSION}.jar"; \
    curl -fSL -O "https://repos.spark-packages.org/graphframes/graphframes/${GRAPHFRAMES_VERSION}/graphframes-${GRAPHFRAMES_VERSION}.jar"

WORKDIR /opt/cryptoguard

# Cài đặt thư viện Python trước khi copy code để tận dụng Docker layer cache.
COPY requirements/ /opt/cryptoguard/requirements/
RUN pip3 install --no-cache-dir -r /opt/cryptoguard/requirements/batch.txt

# Copy phần code cần thiết cho các job batch.
COPY common/ /opt/cryptoguard/common/
COPY config/ /opt/cryptoguard/config/
COPY batch/ /opt/cryptoguard/batch/

# File jar của GraphFrames chứa luôn cả module Python `graphframes` bên trong,
# nên đưa thẳng đường dẫn jar này vào PYTHONPATH để `from graphframes import GraphFrame` chạy mượt.
ENV PYTHONPATH="/opt/cryptoguard:/opt/spark/jars/graphframes-${GRAPHFRAMES_VERSION}.jar" \
    PAIRS_FILE="/opt/cryptoguard/config/pairs.yaml"

RUN chown -R 185:0 /opt/cryptoguard && chmod -R g+rwX /opt/cryptoguard
USER 185

CMD ["sleep", "infinity"]
