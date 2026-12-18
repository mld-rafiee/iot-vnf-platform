"""Pushes complete hours of the gold tables to a Databricks volume.

Databricks Free Edition cannot reach the cluster, so the cluster sends the
data: one Parquet file per table and hour, e.g.
  <VOLUME_PATH>/vnf_measurements_1s/2026-12-18T19.parquet
The job lists the files already in the volume and uploads only the missing
hours, so a rerun uploads nothing twice. In Databricks, COPY INTO loads the new
files into tables (it skips files it has loaded before).

An hour is pushed once it ended SETTLE_MINUTES ago: by then the streaming
tables have closed its last second and the export has written it.

Environment:
  LAKEHOUSE_PATH    [/data/lakehouse]
  DATABRICKS_HOST   https://dbc-....cloud.databricks.com   (secret databricks)
  DATABRICKS_TOKEN  personal access token                   (secret databricks)
  VOLUME_PATH       [/Volumes/workspace/iot_vnf/landing]
  SETTLE_MINUTES    [15]
"""
import datetime as dt
import glob
import json
import os
import shutil
import tempfile
import urllib.error
import urllib.parse
import urllib.request

ENV = os.environ.get
LAKEHOUSE = ENV("LAKEHOUSE_PATH", "/data/lakehouse")
VOLUME = ENV("VOLUME_PATH", "/Volumes/workspace/iot_vnf/landing").rstrip("/")
SETTLE = dt.timedelta(minutes=int(ENV("SETTLE_MINUTES", "15")))
UTC = dt.timezone.utc

TABLES = ["gold/vnf_measurements_1s", "gold/chain_delay_1s", "gold/vnf_hop_1s"]


def file_name(hour):
    """Hour (UTC) -> file name in the volume."""
    return f"{hour:%Y-%m-%dT%H}.parquet"


def hours_to_push(local_hours, remote_names, now):
    """Hours in the table, ended at least SETTLE ago, with no file in the volume yet."""
    return [h for h in sorted(local_hours)
            if h + dt.timedelta(hours=1) + SETTLE <= now and file_name(h) not in remote_names]


# ── Databricks Files API ─────────────────────────────────────────────────────

def _request(method, path, data=None, query=None):
    url = ENV("DATABRICKS_HOST").rstrip("/") + "/api/2.0/fs" + urllib.parse.quote(path)
    if query:
        url += "?" + urllib.parse.urlencode(query)
    req = urllib.request.Request(url, data=data, method=method,
                                 headers={"Authorization": "Bearer " + ENV("DATABRICKS_TOKEN")})
    if data is not None:
        req.add_header("Content-Type", "application/octet-stream")
    with urllib.request.urlopen(req, timeout=300) as r:
        body = r.read()
    return json.loads(body) if body else {}


def make_dir(path):
    """Creates the directory and its parents; succeeds if it exists."""
    _request("PUT", "/directories" + path)


def list_names(path):
    """File names in a volume directory (all pages)."""
    names, token = set(), None
    while True:
        page = _request("GET", "/directories" + path, query={"page_token": token} if token else None)
        names |= {e["name"] for e in page.get("contents", []) if not e.get("is_directory")}
        token = page.get("next_page_token")
        if not token:
            return names


def upload(local_file, path):
    with open(local_file, "rb") as f:
        _request("PUT", "/files" + path, data=f.read(), query={"overwrite": "true"})


# ── main ─────────────────────────────────────────────────────────────────────

def main():
    from pyspark.sql import SparkSession, functions as F

    spark = (
        SparkSession.builder.appName("databricks-push")
        .master(ENV("SPARK_MASTER", "local[1]"))
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.parquet.compression.codec", "zstd")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    now = dt.datetime.now(UTC)

    for table in TABLES:
        path = os.path.join(LAKEHOUSE, table)
        if not os.path.isdir(os.path.join(path, "_delta_log")):
            print(json.dumps({"table": table, "skipped": "no table"}), flush=True)
            continue
        # hours as epoch seconds: Python datetimes from Spark use the local time zone
        df = spark.read.format("delta").load(path).withColumn(
            "hour_epoch", F.unix_timestamp(F.date_trunc("hour", "second")))
        local = [dt.datetime.fromtimestamp(r[0], UTC) for r in df.select("hour_epoch").distinct().collect()]
        remote_dir = f"{VOLUME}/{os.path.basename(table)}"
        make_dir(remote_dir)
        todo = hours_to_push(local, list_names(remote_dir), now)
        print(json.dumps({"table": table, "hours_local": len(local), "to_push": len(todo)}), flush=True)

        for hour in todo:
            tmp = tempfile.mkdtemp()
            try:
                rows = df.where(F.col("hour_epoch") == int(hour.timestamp()))
                rows.drop("hour_epoch").coalesce(1).write.mode("overwrite").parquet(tmp + "/out")
                part = glob.glob(tmp + "/out/part-*.parquet")[0]
                upload(part, f"{remote_dir}/{file_name(hour)}")
                print(json.dumps({"table": table, "hour": hour.isoformat(),
                                  "bytes": os.path.getsize(part)}), flush=True)
            finally:
                shutil.rmtree(tmp, ignore_errors=True)
    spark.stop()


if __name__ == "__main__":
    main()
