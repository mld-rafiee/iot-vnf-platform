# Spark Structured Streaming + Delta Lake (open source), built from the repo root:
#   docker build --file pipeline/spark/Dockerfile .
#
# Versions (checked 2026-12-12):
#   Apache Spark 4.1.1 : Docker Official Image spark:4.1.1-java21-python3
#                        (Databricks Runtime 18.2 also runs Spark 4.1.0)
#   Delta Lake 4.4.0   : io.delta:delta-spark_4.1_2.13 (built for Spark 4.1)
#   Kafka source       : org.apache.spark:spark-sql-kafka-0-10_2.13 (same version as Spark)
ARG SPARK_VERSION=4.1.1
FROM spark:${SPARK_VERSION}-java21-python3

ARG SPARK_VERSION=4.1.1
ARG DELTA_VERSION=4.4.0
USER root

# Resolve the Delta and Kafka jars with all their dependencies at build time,
# so the pod needs no internet access when it starts.
RUN set -eux; \
    echo 'print("resolved")' > /tmp/noop.py; \
    /opt/spark/bin/spark-submit \
      --conf spark.jars.ivy=/tmp/ivy \
      --packages io.delta:delta-spark_4.1_2.13:${DELTA_VERSION},org.apache.spark:spark-sql-kafka-0-10_2.13:${SPARK_VERSION} \
      /tmp/noop.py; \
    # Ivy names jars <groupId>_<artifactId>-<version>.jar. Add a jar only if Spark
    # does not already ship that artifact (in any version), so no library is on
    # the classpath twice.
    for j in /tmp/ivy/jars/*.jar; do \
      a=$(basename "$j" | sed -E 's/^[^_]+_//; s/-[0-9][^-]*(-[A-Za-z0-9]+)?\.jar$//'); \
      if ls /opt/spark/jars/"$a"-[0-9]*.jar >/dev/null 2>&1; then echo "skip $a (Spark has it)"; \
      else cp "$j" /opt/spark/jars/$(basename "$j" | sed -E 's/^[^_]+_//'); fi; \
    done; \
    rm -rf /tmp/ivy /tmp/noop.py; \
    ls /opt/spark/jars | grep -E "delta|kafka" ; \
    pip install --no-cache-dir --no-deps "delta-spark==${DELTA_VERSION}"

COPY pipeline/spark/jobs /opt/jobs
USER spark
WORKDIR /opt/jobs
