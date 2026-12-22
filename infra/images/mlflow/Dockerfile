# MLflow tracking server + model registry (INF-11). Build: make image-mlflow
# Official MLflow images lack the Postgres driver and boto3; this adds exactly those.
# Both drivers: SQLAlchemy 2.1 maps postgresql:// to psycopg (v3), 2.0 to psycopg2.
ARG PYTHON_BASE_IMAGE=python:3.11-slim
FROM ${PYTHON_BASE_IMAGE}
ARG MLFLOW_VERSION=3.18.0
RUN pip install --no-cache-dir "mlflow==${MLFLOW_VERSION}" "psycopg[binary]>=3.2" "psycopg2-binary>=2.9" "boto3>=1.34" \
    && useradd --uid 10001 --create-home mlflow
USER 10001
EXPOSE 5000
ENTRYPOINT ["mlflow"]
CMD ["server", "--host", "0.0.0.0", "--port", "5000"]
