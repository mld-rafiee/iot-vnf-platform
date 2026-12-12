"""Reads the bronze Delta table and checks it holds exactly the expected rows.

Usage: spark-submit check_bronze.py <expected_rows>
Fails if a record is missing or duplicated (same topic/partition/offset twice).
"""
import sys

from pyspark.sql import SparkSession, functions as F

expected = int(sys.argv[1])
spark = (
    SparkSession.builder.master("local[1]")
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")
df = spark.read.format("delta").load("/data/lakehouse/bronze/kafka_events")
rows = df.count()
unique = df.select("topic", "kafka_partition", "kafka_offset").distinct().count()
print(f"rows={rows} unique={unique} expected={expected}")
df.groupBy("topic").count().show()
spark.sql("DESCRIBE HISTORY delta.`/data/lakehouse/bronze/kafka_events`") \
    .select("version", "operation", F.col("operationMetrics.numOutputRows").alias("rows")).show()
if rows != expected or unique != expected:
    sys.exit("FAIL: bronze does not hold each Kafka record exactly once")
print("PASS")
