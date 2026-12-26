"""
prometheus_export.py - Prometheus (1 s measurements) -> Delta table, one hour at a time.

Writes gold/vnf_measurements_1s: one row per second and VNF, one column per
measurement, for long-term storage and forecasting (Prometheus keeps 7 days).

Each run exports every whole hour (UTC) of the last LOOKBACK_HOURS that is not
in the table yet, oldest first, so a missed run is caught up by the next one.
An hour is written with Delta's replaceWhere on that hour: rerunning it
replaces it instead of adding duplicates.

Per-second values use irate() over the last two samples (1 s apart);
processing delays use a 10 s window because a histogram needs more than one
observation. Values Prometheus does not have for a second stay null.

Settings (environment, defaults in brackets):
  PROMETHEUS_URL  [http://kube-prometheus-stack-prometheus.monitoring.svc:9090]
  LAKEHOUSE_PATH  [/data/lakehouse]
  LOOKBACK_HOURS  [24]   hours checked for gaps (Prometheus keeps 7 days)
  START_HOUR      []     never export hours before this, e.g. 2026-12-17T19 (UTC):
                         the first hour with every column
  HOUR            []     export only this hour, e.g. 2026-12-14T09 (UTC)
  SPARK_MASTER    [local[1]]
"""

import datetime as dt
import json
import os
import sys
import urllib.parse
import urllib.request

ENV = os.environ.get
PROM = ENV("PROMETHEUS_URL", "http://kube-prometheus-stack-prometheus.monitoring.svc:9090").rstrip("/")
ROOT = ENV("LAKEHOUSE_PATH", "/data/lakehouse")
TABLE = f"{ROOT}/gold/vnf_measurements_1s"
LOOKBACK = int(ENV("LOOKBACK_HOURS", "24"))
UTC = dt.timezone.utc
START = (dt.datetime.strptime(ENV("START_HOUR"), "%Y-%m-%dT%H").replace(tzinfo=UTC)
         if ENV("START_HOUR") else None)

CAD = 'job="cadvisor-1s",namespace="vnf"'
KSM_REQUESTS = 'kube_pod_container_resource_requests{namespace="vnf"'   # closed below with the resource
KSM_LIMITS = 'kube_pod_container_resource_limits{namespace="vnf"'


def from_pod(expr, agg="sum"):
    """Series with a pod label (<deployment>-<hash>-<id>) -> one series per VNF (the deployment).

    While a pod is replaced, old and new pod exist for a few seconds: usage is
    summed over them (agg="sum"); configured values take the larger (agg="max").
    """
    return f'{agg} by (vnf) (label_replace({expr}, "vnf", "$1", "pod", "(.+)-[a-z0-9]+-[a-z0-9]+"))'


def from_deployment(expr):
    """kube-state-metrics deployment series -> one series per VNF."""
    return f'max by (vnf) (label_replace({expr}, "vnf", "$1", "deployment", "(.+)"))'


def from_worker(expr, by="vnf"):
    """VNF metrics carry vnf="<vnf>-w0".."-w3" (4 worker processes); sum them per VNF."""
    return f'sum by ({by}) (label_replace({expr}, "vnf", "$1", "vnf", "(.+)-w[0-9]+"))'


# Column name -> PromQL returning one series per VNF (label "vnf").
MEASUREMENTS = {
    "cpu_cores": from_pod(f"irate(container_cpu_usage_seconds_total{{{CAD}}}[5s])"),
    "cpu_throttled_share": f"{from_pod(f'irate(container_cpu_cfs_throttled_periods_total{{{CAD}}}[5s])')}"
                           f" / on (vnf) {from_pod(f'irate(container_cpu_cfs_periods_total{{{CAD}}}[5s])')}",
    # max, not sum: while a pod is replaced or restarted, old and new series exist
    # for a moment, and their sum went up to ~2x the limit (2026-12-22).
    "memory_working_set_bytes": from_pod(f"container_memory_working_set_bytes{{{CAD}}}", "max"),
    "memory_limit_bytes": from_pod(f'{KSM_LIMITS},resource="memory"}}', "max"),
    "messages_per_s": from_worker("irate(vnf_messages_processed_total[5s])"),
    # A VNF has no drop counter until its first drop: 0 for every second it
    # processed messages, so "no drops" is 0, not null.
    "dropped_per_s": from_worker("irate(vnf_messages_dropped_total[5s])")
                     + " or 0 * " + from_worker("irate(vnf_messages_processed_total[5s])"),
    "ingress_bytes_per_s": from_worker("irate(vnf_bytes_ingress_total[5s])"),
    "egress_bytes_per_s": from_worker("irate(vnf_bytes_egress_total[5s])"),
    "udp_rcvbuf_errors_per_s": from_worker("irate(vnf_udp_rcvbuf_errors_total[5s])"),
    "processing_delay_mean_s": f"{from_worker('rate(vnf_processing_delay_seconds_sum[10s])')}"
                               f" / on (vnf) {from_worker('rate(vnf_processing_delay_seconds_count[10s])')}",
    "processing_delay_p95_s": "histogram_quantile(0.95, "
                              + from_worker("rate(vnf_processing_delay_seconds_bucket[10s])", by="vnf, le") + ")",
    # Added 2026-12: saturation, per-pod network, configuration and restarts.
    # Older hours have null in these columns.
    "queue_depth_bytes": from_worker("vnf_queue_depth"),
    "net_rx_bytes_per_s": from_pod(f"irate(container_network_receive_bytes_total{{{CAD}}}[5s])"),
    "net_tx_bytes_per_s": from_pod(f"irate(container_network_transmit_bytes_total{{{CAD}}}[5s])"),
    "net_rx_packets_per_s": from_pod(f"irate(container_network_receive_packets_total{{{CAD}}}[5s])"),
    "net_tx_packets_per_s": from_pod(f"irate(container_network_transmit_packets_total{{{CAD}}}[5s])"),
    "net_rx_dropped_per_s": from_pod(f"irate(container_network_receive_packets_dropped_total{{{CAD}}}[5s])"),
    "net_tx_dropped_per_s": from_pod(f"irate(container_network_transmit_packets_dropped_total{{{CAD}}}[5s])"),
    "cpu_request_cores": from_pod(f'{KSM_REQUESTS},resource="cpu"}}', "max"),
    "cpu_limit_cores": from_pod(f'{KSM_LIMITS},resource="cpu"}}', "max"),
    "memory_request_bytes": from_pod(f'{KSM_REQUESTS},resource="memory"}}', "max"),
    "replicas_desired": from_deployment('kube_deployment_spec_replicas{namespace="vnf"}'),
    "replicas_available": from_deployment('kube_deployment_status_replicas_available{namespace="vnf"}'),
    # Cumulative per running pod (a new pod starts from 0); the change between
    # two rows is the number of new restarts. max, not sum: while
    # kube-state-metrics is restarted, its old and new instance report the same
    # counter, and a sum would double it for a few minutes.
    "restarts_total": from_pod('kube_pod_container_status_restarts_total{namespace="vnf"}', "max"),
    # Time (epoch s) of the container's last stop, only if that stop was an OOM
    # kill. dbt turns it into oom_killed = 1 at that second. Replaces
    # oom_events_total (kubelet's container_oom_events_total): that counter
    # belongs to the killed container and the restarted one starts at 0, so it
    # stayed 0 while VNFs were OOM-killed (2026-12-23).
    # Both sides are reduced to one series per container first: while
    # kube-state-metrics is restarted or moved, its old and new instance report
    # the same container for a few minutes, and a join with two matches fails the
    # whole query with HTTP 422 (2026-12-24, during the Kubernetes upgrade).
    "last_oom_kill_ts": from_pod(
        'max by (namespace, pod, container) (kube_pod_container_status_last_terminated_timestamp{namespace="vnf"})'
        ' * on (namespace, pod, container) group_left'
        ' max by (namespace, pod, container) (kube_pod_container_status_last_terminated_reason{namespace="vnf",reason="OOMKilled"})', "max"),
}
COLUMNS = list(MEASUREMENTS)


def query_range(expr, start, end):
    """Prometheus /api/v1/query_range at 1 s steps; start and end inclusive (epoch seconds)."""
    qs = urllib.parse.urlencode({"query": expr, "start": start, "end": end, "step": "1"})
    with urllib.request.urlopen(f"{PROM}/api/v1/query_range?{qs}", timeout=120) as r:
        body = json.load(r)
    if body.get("status") != "success":
        raise RuntimeError(f"Prometheus error for {expr[:80]}: {body}")
    return body["data"]["result"]


def fetch_hour(hour_start: dt.datetime):
    """All measurements for one hour -> list of row dicts (one per second and VNF)."""
    start = int(hour_start.timestamp())
    end = start + 3599
    rows = {}
    for col, expr in MEASUREMENTS.items():
        for series in query_range(expr, start, end):
            vnf = series["metric"].get("vnf")
            if not vnf:
                continue
            for t, v in series["values"]:
                row = rows.setdefault((int(float(t)), vnf), {"vnf": vnf, "ts": int(float(t))})
                val = float(v)
                row[col] = None if val != val or val in (float("inf"), float("-inf")) else val
    return [rows[k] for k in sorted(rows)]


def hours_to_export(existing, now: dt.datetime, hour: str = None):
    """Whole hours (UTC) of the last LOOKBACK hours that are not in `existing` (and not before START)."""
    if hour:
        return [dt.datetime.strptime(hour, "%Y-%m-%dT%H").replace(tzinfo=UTC)]
    last = now.replace(minute=0, second=0, microsecond=0) - dt.timedelta(hours=1)
    return [h for h in (last - dt.timedelta(hours=i) for i in range(LOOKBACK - 1, -1, -1))
            if h not in existing and (START is None or h >= START)]


def main():
    from pyspark.sql import SparkSession, functions as F
    from pyspark.sql.types import DoubleType, LongType, StringType, StructField, StructType

    spark = (
        SparkSession.builder.appName("prometheus-export")
        .master(ENV("SPARK_MASTER", "local[1]"))
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.parquet.compression.codec", "zstd")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    schema = StructType([StructField("vnf", StringType()), StructField("ts", LongType())]
                        + [StructField(c, DoubleType()) for c in COLUMNS])

    existing = set()
    if os.path.isdir(f"{TABLE}/_delta_log"):
        # Compare as epoch seconds: PySpark turns timestamps into naive datetimes
        # in the Python process's local time zone, not the session's UTC.
        existing = {dt.datetime.fromtimestamp(r.t, UTC) for r in
                    spark.read.format("delta").load(TABLE)
                    .select(F.unix_timestamp("hour").alias("t")).distinct().collect()}

    todo = hours_to_export(existing, dt.datetime.now(UTC), ENV("HOUR"))
    print(f"prometheus-export: {len(todo)} hour(s) to export -> {TABLE}", flush=True)
    failed = 0
    for h in todo:
        rows = fetch_hour(h)
        if not rows:
            print(json.dumps({"hour": h.isoformat(), "rows": 0, "note": "no data in Prometheus"}), flush=True)
            failed += 1
            continue
        df = (spark.createDataFrame([[r.get(c) for c in ["vnf", "ts"] + COLUMNS] for r in rows], schema)
              .withColumn("second", F.timestamp_seconds("ts")).drop("ts")
              .withColumn("hour", F.date_trunc("hour", "second"))
              .withColumn("event_date", F.to_date("second")))
        cond = f"hour = TIMESTAMP '{h.strftime('%Y-%m-%d %H:%M:%S')}'"
        (df.write.format("delta").mode("overwrite").option("replaceWhere", cond)
         .option("mergeSchema", "true")   # new columns are added to the table
         .partitionBy("event_date").save(TABLE))
        vnfs = sorted({r["vnf"] for r in rows})
        print(json.dumps({"hour": h.isoformat(), "rows": len(rows), "vnfs": vnfs}), flush=True)
    spark.stop()
    if failed and failed == len(todo):
        sys.exit("prometheus-export: Prometheus returned no data for any hour")


if __name__ == "__main__":
    main()
