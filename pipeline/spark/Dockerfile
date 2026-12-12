# Spark Structured Streaming + Delta Lake (open source), built from the repo root:
#   docker build --file pipeline/spark/Dockerfile .
#
# Versions (checked 2026-12-12):
#   Apache Spark 4.1.1 : Docker Official Image spark:4.1.1-java21-python3
#                        (Databricks Runtime 18.2 also runs Spark 4.1.0)
#   Delta Lake 4.4.0   : io.delta:delta-spark_4.1_2.13 (built for Spark 4.1)
#   Kafka source       : org.apache.spark:spark-sql-kafka-0-10_2.13 (same version as Spark)
ARG SPARK_VERSION=4.1.1
ARG DELTA_VERSION=4.4.0

# Stage 1: Maven downloads the two connectors and their runtime dependencies.
# (Spark's own --packages/Ivy resolver failed in the build container with
# "module not found" although both artifacts are on Maven Central.)
FROM maven:3.9-eclipse-temurin-21 AS jars
ARG SPARK_VERSION
ARG DELTA_VERSION
WORKDIR /deps
COPY pipeline/spark/pom.xml .
RUN mvn -B -q -Dspark.version=${SPARK_VERSION} -Ddelta.version=${DELTA_VERSION} \
      dependency:copy-dependencies -DincludeScope=runtime -DoutputDirectory=/deps/jars \
 && ls /deps/jars

# Stage 2: the Spark image plus only the jars Spark does not already ship.
FROM spark:${SPARK_VERSION}-java21-python3
ARG DELTA_VERSION
USER root
COPY --from=jars /deps/jars /tmp/jars
# Maven names jars <artifactId>-<version>.jar. Skip an artifact Spark already has
# (in any version), so no library is on the classpath twice.
RUN set -eu; \
    for j in /tmp/jars/*.jar; do \
      f=$(basename "$j"); a=$(echo "$f" | sed -E 's/-[0-9][^-]*(-[A-Za-z0-9]+)?\.jar$//'); \
      if ls /opt/spark/jars/"$a"-[0-9]*.jar >/dev/null 2>&1; then echo "skip $f (Spark has $a)"; \
      else echo "add  $f"; cp "$j" /opt/spark/jars/; fi; \
    done; \
    rm -rf /tmp/jars; \
    pip install --no-cache-dir --no-deps "delta-spark==${DELTA_VERSION}"

COPY pipeline/spark/jobs /opt/jobs
USER spark
WORKDIR /opt/jobs
