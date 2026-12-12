"""
bronze_ingest.py - Kafka -> Bronze Delta table (medallion architecture, layer 1).

Bronze keeps every Kafka record exactly as received, plus where it came from
(topic, partition, offset, Kafka timestamp) and when it was ingested. Nothing
is parsed or dropped here; Silver does validation.

Exactly-once into Delta: the checkpoint stores the Kafka offsets of each
committed micro-batch, and the Delta transaction log makes each batch commit
atomic, so a restart neither loses nor duplicates records.

Every setting comes from an environment variable (defaults in brackets):
  KAFKA_BOOTSTRAP     [iot-kafka-kafka-bootstrap.kafka.svc.cluster.local:9092]
  KAFKA_TOPICS        [sfc1-egress,sfc2-egress]
  STARTING_OFFSETS    [latest]       first start only; later starts use the checkpoint
  MAX_OFFSETS_PER_TRIGGER [200000]   upper bound per micro-batch
  TRIGGER             [30 seconds]   micro-batch interval; "once" = process what is there and stop
  LAKEHOUSE_PATH      [/data/lakehouse]
  SPARK_MASTER        [local[2]]
"""

import json
import os
import time

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "iot-kafka-kafka-bootstrap.kafka.svc.cluster.local:9092")
TOPICS = os.environ.get("KAFKA_TOPICS", "sfc1-egress,sfc2-egress")
STARTING = os.environ.get("STARTING_OFFSETS", "latest")
MAX_OFFSETS = os.environ.get("MAX_OFFSETS_PER_TRIGGER", "200000")
TRIGGER = os.environ.get("TRIGGER", "30 seconds")
ROOT = os.environ.get("LAKEHOUSE_PATH", "/data/lakehouse")
TABLE = f"{ROOT}/bronze/kafka_events"
CHECKPOINT = f"{ROOT}/_checkpoints/bronze_kafka_events"


def spark_session() -> SparkSession:
    return (
        SparkSession.builder.appName("bronze-ingest")
        .master(os.environ.get("SPARK_MASTER", "local[2]"))
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )


def bronze(raw):
    """Kafka records -> bronze rows. Pure function, so it can be tested on its own."""
    return raw.select(
        F.col("topic"),
        F.col("partition").alias("kafka_partition"),
        F.col("offset").alias("kafka_offset"),
        F.col("timestamp").alias("kafka_ts"),
        F.col("key").cast("string").alias("key"),
        F.col("value").cast("string").alias("value"),
        F.current_timestamp().alias("ingest_ts"),
        F.to_date(F.col("timestamp")).alias("event_date"),
    )


def main():
    spark = spark_session()
    spark.sparkContext.setLogLevel("WARN")
    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", BOOTSTRAP)
        .option("subscribe", TOPICS)
        .option("startingOffsets", STARTING)
        .option("maxOffsetsPerTrigger", MAX_OFFSETS)
        # Kafka may delete data before it is read (short retention); log, do not crash.
        .option("failOnDataLoss", "false")
        .load()
    )
    writer = (
        bronze(raw).writeStream.format("delta")
        .option("checkpointLocation", CHECKPOINT)
        .partitionBy("topic", "event_date")
        .outputMode("append")
    )
    writer = writer.trigger(availableNow=True) if TRIGGER == "once" else writer.trigger(processingTime=TRIGGER)
    query = writer.start(TABLE)
    print(f"bronze-ingest: {TOPICS} -> {TABLE} (trigger {TRIGGER})", flush=True)
    # One progress line per minute: rows in the last batch, input and processing
    # rate, and how long the batch took (evidence for sizing the pod).
    while query.isActive:
        query.awaitTermination(60)
        p = query.lastProgress
        if p:
            print(json.dumps({
                "batch": p["batchId"], "rows": p["numInputRows"],
                "input_rows_per_s": round(p.get("inputRowsPerSecond") or 0, 1),
                "processed_rows_per_s": round(p.get("processedRowsPerSecond") or 0, 1),
                "batch_ms": p["durationMs"].get("triggerExecution"),
            }), flush=True)
    if query.exception():
        raise SystemExit(f"bronze-ingest failed: {query.exception()}")


if __name__ == "__main__":
    main()
