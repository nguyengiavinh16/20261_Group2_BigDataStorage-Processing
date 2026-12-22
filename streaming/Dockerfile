# One PyFlink image for both jobs (normalizer, detector). Build from repo root: make image-streaming
# Pinned to 1.20.5 matching infra/versions.env (FLINK_IMAGE) and flink-sql-connector-kafka 3.3.0-1.20.
FROM flink:1.20.5-scala_2.12-java17

ARG KAFKA_CONNECTOR=flink-sql-connector-kafka-3.3.0-1.20.jar
RUN apt-get update -y && apt-get install -y --no-install-recommends python3 python3-pip python3-dev \
    && rm -rf /var/lib/apt/lists/* && ln -sf /usr/bin/python3 /usr/bin/python
RUN wget -q -P /opt/flink/lib \
    https://repo1.maven.org/maven2/org/apache/flink/flink-sql-connector-kafka/3.3.0-1.20/${KAFKA_CONNECTOR}

WORKDIR /app
COPY streaming/requirements.txt /app/streaming/requirements.txt
RUN pip3 install --no-cache-dir -r /app/streaming/requirements.txt
# libs/common goes on PYTHONPATH instead of `pip install`: Ubuntu 22.04's pip 22 + setuptools 59 ignore PEP 621
# metadata and installed it as "UNKNOWN" with no modules (ModuleNotFoundError: cryptoguard_common). Upgrading
# setuptools system-wide could break PyFlink, so only its runtime deps (libs/common/pyproject.toml) are installed.
RUN pip3 install --no-cache-dir "pyyaml>=6" "jsonschema>=4.21"
COPY libs/common /app/libs/common
COPY config /app/config
COPY contracts /app/contracts
COPY streaming/normalizer/src /app/streaming/normalizer/src
COPY streaming/detector/src /app/streaming/detector/src
ENV CG_ROOT=/app PYTHONPATH=/app/libs/common/src:/app/streaming/normalizer/src:/app/streaming/detector/src PYTHONUNBUFFERED=1
RUN python3 -c "import cryptoguard_common.config"   # fail the build, not the Flink job
