# PySpark ships the full Spark distribution (JVM, jars, CLI) inside the wheel,
# so the only external runtime dependency is a JRE.
#
# Pinned to the -bookworm variant on purpose: python:3.11-slim now tracks
# Debian 13 (trixie), which dropped openjdk-17. Spark 3.5 supports Java 17.
FROM python:3.11-slim-bookworm

RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-17-jre-headless curl \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /opt/app
ENV PYTHONUNBUFFERED=1
ENV PYSPARK_PYTHON=python3
# `java` is resolved from PATH (JRE installed via apt); no JAVA_HOME so the
# image works on both amd64 and arm64 hosts.

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY config.py main.py backfill.py ./
COPY pipeline/ ./pipeline/

# Checkpoint base (overridden to /data/checkpoints in docker-compose).
RUN mkdir -p /data/checkpoints
EXPOSE 8090

CMD ["python", "main.py"]
