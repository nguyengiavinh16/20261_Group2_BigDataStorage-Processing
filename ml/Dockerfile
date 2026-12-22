# Build from repo root. Local kind only; runtime endpoints/credentials are configuration.
FROM python:3.11-slim
RUN apt-get update && apt-get install -y --no-install-recommends libgomp1 && rm -rf /var/lib/apt/lists/*
WORKDIR /app
COPY libs/common /app/libs/common
COPY ml/requirements.txt /app/ml/requirements.txt
RUN pip install --no-cache-dir /app/libs/common -r /app/ml/requirements.txt
COPY config /app/config
COPY contracts /app/contracts
COPY streaming/detector/src /app/streaming/detector/src
COPY ml/src /app/ml/src
COPY ml/config /app/ml/config
RUN useradd --uid 10001 --create-home cg
ENV CG_ROOT=/app CG_PROFILE=local PYTHONPATH=/app/ml/src:/app/streaming/detector/src PYTHONUNBUFFERED=1
USER 10001
CMD ["python", "-m", "cg_ml.retraining.pipeline"]
