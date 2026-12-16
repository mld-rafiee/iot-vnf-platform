"""Describe a Delta table: rows, time range, rows per hour (min/max), and the
share of empty (null) values per column.

Usage: spark-submit describe_table.py <table path> [time column, default "second"]
Example: spark-submit describe_table.py /data/lakehouse/gold/vnf_measurements_1s
"""
import sys

from pyspark.sql import SparkSession, functions as F

path = sys.argv[1]
tcol = sys.argv[2] if len(sys.argv) > 2 else "second"
spark = (SparkSession.builder.appName("describe-table").master("local[1]")
         .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
         .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
         .config("spark.sql.session.timeZone", "UTC")
         .getOrCreate())
spark.sparkContext.setLogLevel("ERROR")
df = spark.read.format("delta").load(path)
n = df.count()
r = df.agg(F.min(tcol).alias("first"), F.max(tcol).alias("last")).first()
print(f"\n{path}\nrows: {n}   first: {r['first']} UTC   last: {r['last']} UTC")
per_hour = df.groupBy(F.date_trunc("hour", tcol).alias("h")).count()
s = per_hour.agg(F.count("*").alias("hours"), F.min("count").alias("min"), F.max("count").alias("max")).first()
print(f"hours: {s['hours']}   rows per hour: min {s['min']}, max {s['max']}")
print("\nempty (null) share per column:")
nulls = df.agg(*[F.avg(F.col(c).isNull().cast("double")).alias(c) for c in df.columns]).first()
for c in df.columns:
    print(f"  {c:28s} {nulls[c] * 100:6.2f} %")
