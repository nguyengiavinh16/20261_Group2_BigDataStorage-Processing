# cg-mltrain: the cg-batch Spark image + ml/src + the MLflow client, for the MLlib retraining job.
# Built FROM cg-batch so Iceberg/S3/Kafka jars and cg_batch.spark_session stay identical (R4 owns them).
# Build from repo root after `make image-batch`:  make image-mltrain
ARG BASE_IMAGE=cg-batch:dev
FROM ${BASE_IMAGE}
ARG MLFLOW_VERSION
USER root
# mlflow-skinny: tracking/registry client + flavours without the server; the server (cg-mlflow) proxies
# artifacts to MinIO, so the job needs no S3 keys for MLflow (infra/k8s/mlflow/mlflow.yaml).
# scikit-learn + xgboost: cg_batch.jobs.compare_pump_models (1.7.2 is the last scikit-learn for Python 3.10).
RUN pip3 install --no-cache-dir "mlflow-skinny==${MLFLOW_VERSION}" scikit-learn==1.7.2 xgboost-cpu==3.2.0
COPY ml/src /app/ml/src
ENV PYTHONPATH=/app/batch/src:/app/ml/src \
    MLFLOW_TRACKING_URI=http://cg-mlflow.cg-batch:5000
USER spark
