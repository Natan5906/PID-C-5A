FROM python:3.12-slim-bookworm

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH=/app \
    JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64 \
    SPARK_LOCAL_IP=127.0.0.1

WORKDIR /app

RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-17-jre-headless \
    && rm -rf /var/lib/apt/lists/*

COPY requirements-pipeline.txt ./requirements-pipeline.txt
RUN pip install --no-cache-dir -r requirements-pipeline.txt \
    && useradd --create-home pipeline

COPY --chown=pipeline:pipeline . ./src/
USER pipeline

CMD ["python", "-m", "src.simulator", "--config", "/app/src/config/simulator.example.yaml"]
