"""Unit tests of the lakehouse transformations on static DataFrames (no Kafka, no Delta).

Run: python -m pytest -q pipeline/spark/tests/test_transforms.py
"""
import datetime
import json
import os
import sys

import pytest
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "jobs"))
import lakehouse_ingest as L  # noqa: E402

BASE = 1_800_000_000.0   # 2027-01-15 08:00:00 UTC, a whole second


def message(i, chain="sfc1"):
    """Message i: created at BASE + i/100, three hops with known delays."""
    tx = BASE + i / 100
    hops, t = [], tx
    for vnf, transit, proc in (("firewall", 0.002, 0.001), ("dpi", 0.003, 0.004), ("nat", 0.001, 0.0005)):
        recv = t + transit
        hops.append({"vnf": vnf, "recv_ts": recv, "send_ts": recv + proc, "processing_delay": proc})
        t = recv + proc
    recv_server = t + 0.010
    return {"sensor_id": f"s{i % 7}", "type": "temperature", "gateway_id": "gw-01", "sfc_target": chain,
            "timestamp": tx - 1.0, "tx_ts": tx, "server_recv_ts": recv_server,
            "chain_delay_s": recv_server - tx, "e2e_delay_s": recv_server - tx + 1.0, "sfc_hops": hops}


@pytest.fixture(scope="module")
def spark():
    s = SparkSession.builder.master("local[1]").config("spark.sql.shuffle.partitions", "1").getOrCreate()
    s.sparkContext.setLogLevel("ERROR")
    yield s
    s.stop()


@pytest.fixture(scope="module")
def raw(spark):
    rows = [("sfc1-egress", i % 3, i, datetime.datetime(2027, 1, 15, 8, 0, 0), b"k",
             json.dumps(message(i)).encode()) for i in range(20000)]
    return spark.createDataFrame(
        rows, "topic string, partition int, offset long, timestamp timestamp, key binary, value binary")


def test_sample_is_about_one_percent_and_deterministic(raw):
    a = L.bronze_sample(raw, 100)
    n = a.count()
    assert 140 <= n <= 260, n                       # 1% of 20,000 = 200
    assert {r.kafka_offset for r in a.collect()} == {r.kafka_offset for r in L.bronze_sample(raw, 100).collect()}
    assert a.where("value IS NULL").count() == 0


def test_chain_delay_counts_every_message(raw):
    g = L.chain_delay_1s(L.parse(raw))
    assert g.agg({"messages": "sum"}).first()[0] == 20000
    assert g.count() == 201                          # 200 s of messages, shifted by the ~18 ms chain delay
    r = g.orderBy("second").collect()[1]
    assert r.messages == 100
    assert r.chain_delay_mean_s == pytest.approx(0.0215, abs=1e-6)
    assert r.e2e_delay_mean_s == pytest.approx(1.0215, abs=1e-6)


def test_vnf_hop_transit_and_processing(raw):
    h = {(r.vnf, r.hop_index): r for r in
         L.vnf_hop_1s(L.parse(raw)).groupBy("vnf", "hop_index")
         .agg(F.sum("messages").alias("messages"), F.avg("transit_mean_s").alias("transit"),
              F.avg("processing_mean_s").alias("processing")).collect()}
    assert set(h) == {("firewall", 0), ("dpi", 1), ("nat", 2)}
    for (vnf, _), transit, proc in ((("firewall", 0), 0.002, 0.001), (("dpi", 1), 0.003, 0.004),
                                     (("nat", 2), 0.001, 0.0005)):
        r = h[(vnf, _)]
        assert r.messages == 20000
        assert r.transit == pytest.approx(transit, abs=1e-6)
        assert r.processing == pytest.approx(proc, abs=1e-9)
