# =============================================================================
# FILE: infra/docker/airflow/Dockerfile
# THUỘC PHẦN: Người 4 – Batch, Lakehouse & Graph
#
# NÓ LÀM GÌ:
#   Tạo image Apache Airflow 2.10.3 có sẵn Java 17, PySpark 3.5.3, các file .jar
#   Iceberg/S3/Postgres/GraphFrames và thư viện Kubernetes provider.
#
#   Hãy hình dung Airflow là "người quản đốc nhà máy" cầm cuốn lịch: đúng 1 giờ
#   sáng mỗi ngày sẽ bấm nút cho xe đi lấy hàng (PythonOperator tải file về
#   Bronze), rồi bấm nút cho dây chuyền chế biến chạy (BashOperator gọi
#   `spark-submit` ở chế độ local hoặc gửi đơn lên Kubernetes ở chế độ `k8s`).
#
# VÌ SAO CẦN:
#   Image Airflow chuẩn chỉ có Python, không có Java (JRE) hay PySpark. Khi chạy
#   local bằng `docker-compose.yml` (`CG_SPARK_MODE=local`), `BashOperator` cần
#   gọi `spark-submit` ngay bên trong container Airflow để biến dữ liệu từ
#   Bronze thành Silver và Gold mà không cần dựng cụm K8s phức tạp.
#
# ĐẦU VÀO / ĐẦU RA:
#   - Đầu vào: Image `apache/airflow:2.10.3-python3.11`, `requirements/batch.txt`,
#     và code `common/`, `config/`, `batch/`.
#   - Đầu ra: Image `cryptoguard/airflow:dev` phục vụ service `airflow` (cổng 8082).
#
# CÁCH CHẠY:
#   docker build -f infra/docker/airflow/Dockerfile -t cryptoguard/airflow:dev .
#   docker compose --profile airflow up -d --build
#
# THUẬT NGỮ:
#   - DAG (Directed Acyclic Graph): sơ đồ các bước công việc có thứ tự trước-sau,
#     không có vòng lặp (ví dụ: tải file Bronze xong mới chạy Silver, xong mới
#     chạy Gold).
#   - Iceberg / Bronze / Silver / Gold: kiến trúc hồ dữ liệu 3 tầng lưu trên MinIO.
# =============================================================================
FROM apache/airflow:2.10.3-python3.11

USER root

# Cài Java 17 (bắt buộc để chạy Spark JVM ở chế độ local) và curl để tải .jar.
RUN apt-get update && apt-get install -y --no-install-recommends \
        openjdk-17-jre-headless \
        curl \
        ca-certificates \
        procps \
    && rm -rf /var/lib/apt/lists/*

# Thiết lập JAVA_HOME tự động theo kiến trúc CPU (amd64 hoặc arm64).
RUN ln -s "/usr/lib/jvm/java-17-openjdk-$(dpkg --print-architecture)" /usr/lib/jvm/java-17-openjdk
ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk \
    PATH="/usr/lib/jvm/java-17-openjdk/bin:${PATH}"

# Tải sẵn các file .jar giống hệt container Spark vào /opt/spark-jars.
ARG ICEBERG_VERSION=1.6.1
ARG HADOOP_AWS_VERSION=3.3.4
ARG AWS_SDK_V1_VERSION=1.12.262
ARG PG_JDBC_VERSION=42.7.4
ARG GRAPHFRAMES_VERSION=0.8.4-spark3.5-s_2.12

RUN set -eux; \
    mkdir -p /opt/spark-jars /opt/cryptoguard; \
    cd /opt/spark-jars; \
    curl -fSL -O "https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-spark-runtime-3.5_2.12/${ICEBERG_VERSION}/iceberg-spark-runtime-3.5_2.12-${ICEBERG_VERSION}.jar"; \
    curl -fSL -O "https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-aws-bundle/${ICEBERG_VERSION}/iceberg-aws-bundle-${ICEBERG_VERSION}.jar"; \
    curl -fSL -O "https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/${HADOOP_AWS_VERSION}/hadoop-aws-${HADOOP_AWS_VERSION}.jar"; \
    curl -fSL -O "https://repo1.maven.org/maven2/com/amazonaws/aws-java-sdk-bundle/${AWS_SDK_V1_VERSION}/aws-java-sdk-bundle-${AWS_SDK_V1_VERSION}.jar"; \
    curl -fSL -O "https://repo1.maven.org/maven2/org/postgresql/postgresql/${PG_JDBC_VERSION}/postgresql-${PG_JDBC_VERSION}.jar"; \
    curl -fSL -O "https://repos.spark-packages.org/graphframes/graphframes/${GRAPHFRAMES_VERSION}/graphframes-${GRAPHFRAMES_VERSION}.jar"; \
    chown -R airflow:0 /opt/spark-jars /opt/cryptoguard

COPY --chown=airflow:0 requirements/ /opt/cryptoguard/requirements/

# Airflow bắt buộc cài pip dưới quyền user `airflow`.
USER airflow

RUN pip install --no-cache-dir \
        -r /opt/cryptoguard/requirements/batch.txt \
        "apache-airflow-providers-cncf-kubernetes>=8.0.0" \
    && PYSPARK_JARS_DIR="$(python -c 'import os, pyspark; print(os.path.join(os.path.dirname(pyspark.__file__), "jars"))')" \
    && cp /opt/spark-jars/*.jar "${PYSPARK_JARS_DIR}/"

COPY --chown=airflow:0 common/ /opt/cryptoguard/common/
COPY --chown=airflow:0 config/ /opt/cryptoguard/config/
COPY --chown=airflow:0 batch/ /opt/cryptoguard/batch/

ENV PYTHONPATH="/opt/cryptoguard:/opt/spark-jars/graphframes-${GRAPHFRAMES_VERSION}.jar" \
    PAIRS_FILE="/opt/cryptoguard/config/pairs.yaml" \
    CG_SPARK_MODE="local"

WORKDIR /opt/cryptoguard
