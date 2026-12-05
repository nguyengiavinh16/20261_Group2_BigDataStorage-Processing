# =============================================================================
# FILE: infra/docker/flink/Dockerfile
# THUỘC PHẦN: Người 1 – Hạ tầng (phục vụ Người 2, Người 3)
#
# NÓ LÀM GÌ:
#   Tạo image Flink có thêm Python (PyFlink) và code của nhóm, để chạy các job
#   streaming viết bằng Python:
#     - streaming/normalizer/flink_job.py
#     - streaming/detector/flink_job.py
#   Image này dùng cho cả docker-compose (profile "flink") lẫn Flink Kubernetes
#   Operator trên cụm thật (infra/k8s/flink/).
#
# VÌ SAO CẦN:
#   Image Flink gốc chỉ có Java. Muốn chạy job Python thì phải cài thêm Python,
#   thư viện apache-flink, và file .jar "connector" để Flink đọc/ghi được Kafka.
#
# CÁCH BUILD:
#   docker build -f infra/docker/flink/Dockerfile -t cryptoguard/flink:dev .
#
# THUẬT NGỮ:
#   .jar      = gói chương trình Java. Flink cần jar connector Kafka để nói chuyện với Kafka.
#   connector = "phích cắm" giúp Flink kết nối với hệ thống bên ngoài.
# =============================================================================
FROM flink:1.20.0-scala_2.12-java17

# Image gốc dựa trên Ubuntu 22.04, có sẵn Python 3.10. PyFlink 1.20 hỗ trợ 3.8–3.11.
RUN apt-get update && apt-get install -y --no-install-recommends python3 python3-pip python3-dev \
    && ln -sf /usr/bin/python3 /usr/bin/python \
    && rm -rf /var/lib/apt/lists/*

# Connector Kafka cho Flink 1.20.
RUN wget -q -P /opt/flink/lib/ \
    https://repo1.maven.org/maven2/org/apache/flink/flink-sql-connector-kafka/3.3.0-1.20/flink-sql-connector-kafka-3.3.0-1.20.jar

COPY requirements/ /opt/cryptoguard/requirements/
RUN pip3 install --no-cache-dir -r /opt/cryptoguard/requirements/streaming.txt \
    && pip3 install --no-cache-dir mlflow-skinny scikit-learn xgboost numpy pandas

COPY common/ /opt/cryptoguard/common/
COPY config/ /opt/cryptoguard/config/
COPY streaming/ /opt/cryptoguard/streaming/
COPY ml/ /opt/cryptoguard/ml/

ENV PYTHONPATH=/opt/cryptoguard \
    PAIRS_FILE=/opt/cryptoguard/config/pairs.yaml
WORKDIR /opt/cryptoguard
