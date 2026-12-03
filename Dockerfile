# syntax=docker/dockerfile:1

# ---- runtime image ---------------------------------------------------------
FROM python:3.11-slim-bookworm AS base

# PySpark needs a JVM (Spark 3.5 supports Java 17); procps provides `ps` for Spark scripts.
RUN apt-get update \
 && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps \
 && rm -rf /var/lib/apt/lists/*

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=1 \
    VRP_WAREHOUSE=/data/warehouse \
    VRP_LOG_FILE=/data/logs/pipeline.jsonl

WORKDIR /app
COPY pyproject.toml ./
COPY src ./src
RUN pip install .

# Sample batches are generated (deterministic, seed 42) and baked in so the
# image can demo itself with no mounts.
RUN python -m vrp.cli make-sample --out data/sample --broken-out data/sample_broken

RUN useradd --create-home --uid 1000 vrp \
 && mkdir -p /data \
 && chown -R vrp:vrp /data /app
USER vrp

ENTRYPOINT ["python", "-m", "vrp.cli"]
CMD ["--help"]

# ---- test image: `docker build --target test .` runs the suite inside the container
FROM base AS test
USER root
RUN pip install ".[dev]"
COPY tests ./tests
RUN chown -R vrp:vrp /app
USER vrp
ENTRYPOINT ["python", "-m", "pytest"]
CMD []

# ---- runtime image: last stage, so `docker build .` produces this ----
FROM base AS runtime
