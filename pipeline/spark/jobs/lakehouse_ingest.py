"""
lakehouse_ingest.py - Kafka (chain egress) -> Delta tables, three streaming queries.

Why not every message in bronze: at ~7,000 messages/s, full-rate bronze grew
5.3 GB/hour on the 18 GB volume. Like sFlow on a switch, every message is
COUNTED (in the per-second tables) but only a 1:N sample is KEPT whole.

  bronze/kafka_events_sample  1:SAMPLE_RATE of the raw Kafka records, unchanged.
                              The sample is deterministic (hash of topic,
                              partition, offset), so a rerun keeps the same records.
  gold/chain_delay_1s         every message, per second x chain x gateway x
                              sensor type: count, chain delay and end-to-end
                              delay (mean, p50, p95, p99, max).
  gold/vnf_hop_1s             every message, per second x chain x VNF: count,
                              VNF processing delay and transit delay into the
                              VNF (mean, p95, max).

Delay definitions (all in seconds; fields written by the VNFs and the server):
  chain_delay_s   server_recv_ts - tx_ts (gateway transmit -> server receive)
  e2e_delay_s     server_recv_ts - timestamp (reading created -> server receive)
  processing      sfc_hops[i].processing_delay (measured inside one VNF, one clock)
  transit         sfc_hops[i].recv_ts - previous send time (sfc_hops[i-1].send_ts,
                  or tx_ts for the first VNF). Two different nodes' clocks:
                  only as accurate as their NTP synchronisation.

Event time is server_recv_ts. A one-second window is written once the
watermark (latest event time - WATERMARK) has passed it; later messages for
that second are dropped from the aggregate.

Settings (environment, defaults in brackets):
  KAFKA_BOOTSTRAP     [iot-kafka-kafka-bootstrap.kafka.svc.cluster.local:9092]
  KAFKA_TOPICS        [sfc1-egress,sfc2-egress]
  STARTING_OFFSETS    [latest]      first start only; later starts use the checkpoints
  MAX_OFFSETS_PER_TRIGGER [5000000] upper bound per micro-batch and query
  TRIGGER             [1 minute]    "once" = process what is there and stop
  SAMPLE_RATE         [1000]        keep 1 of this many records in bronze
  WATERMARK           [30 seconds]
  LAKEHOUSE_PATH      [/data/lakehouse]
  SPARK_MASTER        [local[2]]
"""

import json
import os

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (ArrayType, DoubleType, StringType, StructField,
                               StructType)

ENV = os.environ.get
BOOTSTRAP = ENV("KAFKA_BOOTSTRAP", "iot-kafka-kafka-bootstrap.kafka.svc.cluster.local:9092")
TOPICS = ENV("KAFKA_TOPICS", "sfc1-egress,sfc2-egress")
STARTING = ENV("STARTING_OFFSETS", "latest")
MAX_OFFSETS = ENV("MAX_OFFSETS_PER_TRIGGER", "5000000")
TRIGGER = ENV("TRIGGER", "1 minute")
SAMPLE_RATE = int(ENV("SAMPLE_RATE", "1000"))
WATERMARK = ENV("WATERMARK", "30 seconds")
ROOT = ENV("LAKEHOUSE_PATH", "/data/lakehouse")

HOP = StructType([
    StructField("vnf", StringType()),
    StructField("recv_ts", DoubleType()),
    StructField("send_ts", DoubleType()),
    StructField("processing_delay", DoubleType()),
])
MESSAGE = StructType([
    StructField("sensor_id", StringType()),
    StructField("type", StringType()),
    StructField("gateway_id", StringType()),
    StructField("sfc_target", StringType()),
    StructField("timestamp", DoubleType()),
    StructField("tx_ts", DoubleType()),
    StructField("server_recv_ts", DoubleType()),
    StructField("chain_delay_s", DoubleType()),
    StructField("e2e_delay_s", DoubleType()),
    StructField("sfc_hops", ArrayType(HOP)),
])
PCTS = (0.5, 0.95, 0.99)   # percentiles reported for the chain delays


def spark_session() -> SparkSession:
    return (
        SparkSession.builder.appName("lakehouse-ingest")
        .master(ENV("SPARK_MASTER", "local[2]"))
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.parquet.compression.codec", "zstd")
        # Every commit adds a log file, and every 10th a checkpoint listing all
        # data files; Delta keeps them 30 days by default. The log only serves
        # time travel, which is not used, so new tables keep it 1 day and write
        # a checkpoint every 100 commits.
        .config("spark.databricks.delta.properties.defaults.logRetentionDuration", "interval 1 days")
        .config("spark.databricks.delta.properties.defaults.checkpointInterval", "100")
        .getOrCreate()
    )


# ---- transformations (pure functions: unit-tested on static DataFrames) ----

def bronze_sample(raw: DataFrame, rate: int = SAMPLE_RATE) -> DataFrame:
    """Deterministic 1:rate sample of Kafka records, kept unchanged."""
    return (
        raw.where(F.pmod(F.xxhash64("topic", "partition", "offset"), F.lit(rate)) == 0)
        .select(
            "topic",
            F.col("partition").alias("kafka_partition"),
            F.col("offset").alias("kafka_offset"),
            F.col("timestamp").alias("kafka_ts"),
            F.col("key").cast("string").alias("key"),
            F.col("value").cast("string").alias("value"),
            F.current_timestamp().alias("ingest_ts"),
            F.to_date("timestamp").alias("event_date"),
        )
    )


def parse(raw: DataFrame) -> DataFrame:
    """Kafka records -> typed messages with an event-time column."""
    m = F.from_json(F.col("value").cast("string"), MESSAGE).alias("m")
    return (
        raw.select("topic", m).select("topic", "m.*")
        .where(F.col("server_recv_ts").isNotNull())
        .withColumn("event_time", F.timestamp_seconds("server_recv_ts"))
    )


def _stats(col: str, name: str, pcts: bool = True):
    out = [F.avg(col).alias(f"{name}_mean_s"), F.max(col).alias(f"{name}_max_s")]
    if pcts:
        out.insert(1, F.percentile_approx(col, list(PCTS), 10000).alias(f"{name}_p50_p95_p99_s"))
    return out


def chain_delay_1s(msgs: DataFrame) -> DataFrame:
    return (
        msgs.groupBy(F.window("event_time", "1 second").alias("w"),
                     F.col("sfc_target").alias("chain"), "gateway_id",
                     F.col("type").alias("sensor_type"))
        .agg(F.count(F.lit(1)).alias("messages"),
             *_stats("chain_delay_s", "chain_delay"),
             *_stats("e2e_delay_s", "e2e_delay"))
        .select(F.col("w.start").alias("second"), "*").drop("w")
        .withColumn("event_date", F.to_date("second"))
    )


def vnf_hop_1s(msgs: DataFrame) -> DataFrame:
    hops = msgs.select("event_time", F.col("sfc_target").alias("chain"), "tx_ts", "sfc_hops",
                       F.posexplode("sfc_hops").alias("pos", "hop"))
    # element_at is 1-based, so element_at(sfc_hops, pos) is the PREVIOUS hop.
    prev_send = F.when(F.col("pos") == 0, F.col("tx_ts")) \
                 .otherwise(F.element_at("sfc_hops", F.col("pos")).getField("send_ts"))
    hops = hops.select("event_time", "chain", F.col("pos").alias("hop_index"),
                       F.col("hop.vnf").alias("vnf"),
                       F.col("hop.processing_delay").alias("processing_s"),
                       (F.col("hop.recv_ts") - prev_send).alias("transit_s"))
    return (
        hops.groupBy(F.window("event_time", "1 second").alias("w"), "chain", "hop_index", "vnf")
        .agg(F.count(F.lit(1)).alias("messages"),
             F.avg("processing_s").alias("processing_mean_s"),
             F.percentile_approx("processing_s", F.lit(0.95), 10000).alias("processing_p95_s"),
             F.max("processing_s").alias("processing_max_s"),
             F.avg("transit_s").alias("transit_mean_s"),
             F.percentile_approx("transit_s", F.lit(0.95), 10000).alias("transit_p95_s"),
             F.max("transit_s").alias("transit_max_s"))
        .select(F.col("w.start").alias("second"), "*").drop("w")
        .withColumn("event_date", F.to_date("second"))
    )


# ---- streaming ----

def kafka_stream(spark):
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", BOOTSTRAP)
        .option("subscribe", TOPICS)
        .option("startingOffsets", STARTING)
        .option("maxOffsetsPerTrigger", MAX_OFFSETS)
        # Kafka keeps 1 hour; if the job is down longer, log the gap, do not crash.
        .option("failOnDataLoss", "false")
        .load()
    )


def start(df, name, partition_cols, mode="append"):
    w = (df.writeStream.format("delta").queryName(name)
         .option("checkpointLocation", f"{ROOT}/_checkpoints/{name}")
         .partitionBy(*partition_cols).outputMode(mode))
    w = w.trigger(availableNow=True) if TRIGGER == "once" else w.trigger(processingTime=TRIGGER)
    return w.start(f"{ROOT}/{name}")


def main():
    spark = spark_session()
    spark.sparkContext.setLogLevel("WARN")
    queries = [
        start(bronze_sample(kafka_stream(spark)), "bronze/kafka_events_sample", ["topic", "event_date"]),
        start(chain_delay_1s(parse(kafka_stream(spark)).withWatermark("event_time", WATERMARK)),
              "gold/chain_delay_1s", ["event_date"]),
        start(vnf_hop_1s(parse(kafka_stream(spark)).withWatermark("event_time", WATERMARK)),
              "gold/vnf_hop_1s", ["event_date"]),
    ]
    print(f"lakehouse-ingest: {TOPICS} -> {ROOT} (trigger {TRIGGER}, sample 1:{SAMPLE_RATE})", flush=True)
    # One line per query per minute: rows read, rates, batch duration.
    while any(q.isActive for q in queries):
        spark.streams.awaitAnyTermination(60)
        spark.streams.resetTerminated()
        for q in queries:
            p = q.lastProgress
            if p:
                print(json.dumps({
                    "query": q.name, "batch": p["batchId"], "rows": p["numInputRows"],
                    "input_rows_per_s": round(p.get("inputRowsPerSecond") or 0, 1),
                    "processed_rows_per_s": round(p.get("processedRowsPerSecond") or 0, 1),
                    "batch_ms": p["durationMs"].get("triggerExecution"),
                }), flush=True)
            if q.exception():
                raise SystemExit(f"{q.name} failed: {q.exception()}")


if __name__ == "__main__":
    main()
