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
# Also set at container level (in addition to spark.executorEnv.PYTHONPATH in
# main.py): the Python UDF worker is a separate process and must be able to
# import this codebase.
ENV PYTHONPATH=/opt/app
# `java` is resolved from PATH (JRE installed via apt); no JAVA_HOME so the
# image works on both amd64 and arm64 hosts.

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# The PyPI `pyspark` wheel does NOT bundle the Structured Streaming Kafka
# connector (format("kafka") would fail with "Failed to find data source:
# kafka"). Fetch the connector plus its missing runtime dependencies
# (versions pinned from the spark-sql-kafka 3.5.9 POM) into the wheel's jars
# directory - every jar in that directory is added to the Spark classpath
# automatically. SHA-1s verified against Maven Central.
RUN set -eux; \
    PYSPARK_JARS="$(python3 -c 'import pyspark, os; print(os.path.join(os.path.dirname(pyspark.__file__), "jars"))')"; \
    base="https://repo1.maven.org/maven2"; \
    fetch() { \
        name="$1"; url="$2"; sha1="$3"; \
        curl -fsSL "$url" -o "$PYSPARK_JARS/$name"; \
        echo "$sha1  $PYSPARK_JARS/$name" | sha1sum -c -; \
    }; \
    fetch "spark-sql-kafka-0-10_2.12-3.5.9.jar" \
          "$base/org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.9/spark-sql-kafka-0-10_2.12-3.5.9.jar" \
          "17ef44bb094642e6cbe4c31283b49b0e524225a3"; \
    fetch "spark-token-provider-kafka-0-10_2.12-3.5.9.jar" \
          "$base/org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.9/spark-token-provider-kafka-0-10_2.12-3.5.9.jar" \
          "a925bf703b98506dd130cb56584eb2e8bd325380"; \
    fetch "kafka-clients-3.4.1.jar" \
          "$base/org/apache/kafka/kafka-clients/3.4.1/kafka-clients-3.4.1.jar" \
          "a2f55251deb3d31a21903a0cfbd4d1fa6b7463ca"; \
    fetch "commons-pool2-2.11.1.jar" \
          "$base/org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar" \
          "8970fd110c965f285ed4c6e40be7630c62db6f68"

COPY config.py main.py backfill.py ./
COPY pipeline/ ./pipeline/

# Checkpoint base (overridden to /data/checkpoints in docker-compose).
RUN mkdir -p /data/checkpoints
EXPOSE 8090

CMD ["python", "main.py"]
