"""Compares the three Delta tables with what they should hold, computed again
from a batch read of the same Kafka topics.

Usage: spark-submit check_lakehouse.py   (env KAFKA_BOOTSTRAP, LAKEHOUSE_PATH)
Fails if the bronze sample is not exactly the expected records (each once),
or if any written one-second row has a wrong message count or is duplicated.
Windows newer than the watermark are not written yet. With a run-once trigger
Spark writes a window only two batches after the watermark passes it (measured
locally: 25 s of 60 s written), so at least half the windows must be there;
every row that is written must be exact.
"""
import os
import sys

from pyspark.sql import functions as F

sys.path.insert(0, "/opt/jobs")
import lakehouse_ingest as L  # noqa: E402

spark = L.spark_session()
spark.sparkContext.setLogLevel("ERROR")
raw = (spark.read.format("kafka").option("kafka.bootstrap.servers", L.BOOTSTRAP)
       .option("subscribe", L.TOPICS).option("startingOffsets", "earliest").load())
table = lambda name: spark.read.format("delta").load(f"{L.ROOT}/{name}")
failures = []


def compare(name, got, expected, keys):
    got_n, uniq_n = got.count(), got.select(*keys).distinct().count()
    joined = got.alias("g").join(expected.alias("e"), keys, "left")
    bad = joined.where("e.messages IS NULL OR g.messages != e.messages")
    wrong = bad.count()
    fewer = bad.where("g.messages < e.messages").count()   # late data left out
    more = bad.where("g.messages > e.messages OR e.messages IS NULL").count()   # a real bug
    exp_n = expected.count()
    print(f"{name}: rows={got_n} unique={uniq_n} expected_windows={exp_n} wrong_counts={wrong} "
          f"(fewer={fewer}, more_or_unknown={more})")
    if wrong:
        bad.select(*[f"g.{k}" for k in keys], F.col("g.messages").alias("got"),
                   F.col("e.messages").alias("expected")).show(5, truncate=False)
    if got_n != uniq_n or wrong or got_n < 0.5 * exp_n:
        failures.append(name)


key = ["topic", "kafka_partition", "kafka_offset"]
got, exp = table("bronze/kafka_events_sample"), L.bronze_sample(raw)
got_n, missing = got.count(), exp.select(*key).subtract(got.select(*key)).count()
extra = got.select(*key).subtract(exp.select(*key)).count()
print(f"bronze sample: rows={got_n} unique={got.select(*key).distinct().count()} "
      f"expected={exp.count()} missing={missing} extra={extra} (of {raw.count()} records)")
if missing or extra or got_n != exp.count():
    failures.append("bronze")

msgs = L.parse(raw)
compare("gold/chain_delay_1s", table("gold/chain_delay_1s"), L.chain_delay_1s(msgs),
        ["second", "chain", "gateway_id", "sensor_type"])
compare("gold/vnf_hop_1s", table("gold/vnf_hop_1s"), L.vnf_hop_1s(msgs),
        ["second", "chain", "hop_index", "vnf"])
table("gold/vnf_hop_1s").groupBy("chain", "vnf").avg("transit_mean_s", "processing_mean_s").show()

if failures:
    sys.exit(f"FAIL: {failures}")
print("PASS")
