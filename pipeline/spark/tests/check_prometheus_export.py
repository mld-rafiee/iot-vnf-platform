"""Checks gold/vnf_measurements_1s after the CI runs against fake_prometheus.py.

Usage: spark-submit check_prometheus_export.py <expected_hours>
Each hour must hold exactly 3600 seconds x 3 VNFs, each (VNF, second) once,
with every measurement column filled, except the hour written by
make_old_table.py (2026-12-14T08), whose newer columns must be null.
"""
import sys

from pyspark.sql import SparkSession, functions as F

sys.path.insert(0, "/opt/jobs")
import prometheus_export as P  # noqa: E402

hours = int(sys.argv[1])
spark = (SparkSession.builder.master("local[1]")
         .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
         .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
         .getOrCreate())
spark.sparkContext.setLogLevel("ERROR")
df = spark.read.format("delta").load(P.TABLE)
rows = df.count()
unique = df.select("vnf", "second").distinct().count()
OLD_HOUR = "hour = TIMESTAMP '2026-12-14 08:00:00'"
new_cols = P.COLUMNS[11:]
nulls = df.where(f"NOT ({OLD_HOUR}) AND ({' OR '.join(f'{c} IS NULL' for c in P.COLUMNS)})").count()
old_hour_ok = df.where(OLD_HOUR).where(" OR ".join(f"{c} IS NULL" for c in P.COLUMNS[:11])).count() == 0 \
    and df.where(OLD_HOUR).where(" OR ".join(f"{c} IS NOT NULL" for c in new_cols)).count() == 0
schema_ok = set(P.COLUMNS) <= set(df.columns)
n_hours = df.select("hour").distinct().count()
expected = hours * 3600 * 3
print(f"rows={rows} unique={unique} expected={expected} hours={n_hours} rows_with_nulls={nulls} "
      f"all_columns={schema_ok} old_hour_kept={old_hour_ok}")
df.groupBy("hour").count().orderBy("hour").show(truncate=False)
if rows != expected or unique != rows or n_hours != hours or nulls or not schema_ok or not old_hour_ok:
    sys.exit("FAIL")
print("PASS")
