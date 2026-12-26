# Phase 4: Lakehouse (Spark Structured Streaming + Delta Lake)

## Status: Complete ✅

## Overview

Phase 4 stores what the chains deliver and what monitoring measures. One
Spark application reads the two egress topics from Kafka and writes three
Delta Lake tables on a local volume on `tool-node-1`; an hourly job copies the
1 s measurements from Prometheus (Phase 3) into a fourth table.

```text
IoT server ──► Kafka (sfc1-egress, sfc2-egress, 1 hour retention)
                  │
                  ▼
          lakehouse-ingest (Spark 4.1.1, namespace lakehouse)
             ├── bronze/kafka_events_sample   1 in 1,000 raw records
             ├── gold/chain_delay_1s          every message, per second
             └── gold/vnf_hop_1s              every message, per second
                  │
                  ▼
          /mnt/lakehouse on tool-node-1 (Delta tables, zstd Parquet)
                  ▲
Prometheus (Phase 3) ── hourly CronJob ──► gold/vnf_measurements_1s
```

By the end of this phase you have:

- A Spark Structured Streaming application with three streaming queries
- A raw sample of the traffic, and per-second delay measurements built from
  every message, per chain, gateway, sensor type and VNF
- A local persistent volume for the tables, and Kafka on persistent storage
- An hourly export of the 1 s VNF measurements from Prometheus into Delta
- CI that runs the application against a real Kafka broker and checks every
  table against the same Kafka data

---

## Background

### Lakehouse and the medallion layers

A **lakehouse** keeps data as open files (Parquet) and adds a transaction log
on top, so the files behave like database tables. **Delta Lake** is that log:
each table is a folder of Parquet files plus `_delta_log/`, where every write
is one numbered JSON commit listing which files belong to the table. A write
either commits completely or not at all, and older versions stay readable.

The tables are organised in **medallion layers**:

| Layer | Holds | Here |
|-------|-------|------|
| Bronze | Raw records, as received | `bronze/kafka_events_sample` |
| Silver | Cleaned, typed records | Not stored (see below); parsing happens inside the gold queries |
| Gold | Aggregates ready for analysis | `gold/chain_delay_1s`, `gold/vnf_hop_1s` |

### Why not every message

At the measured rate (about 6,000 to 7,000 messages per second on the two
egress topics), storing every raw message grew by **5.3 GB per hour**. The
volume is 20 GB (18 GB usable). Network monitoring solves the same problem with sampling:
sFlow on a switch counts every packet but exports only a sample of them. This
phase does the same:

- every message is **counted** in the per-second gold tables
- one message in 1,000 is **kept whole** in bronze

### Event time and watermarks

The gold tables group messages by the second in which the IoT server received
them (`server_recv_ts`, the event time). A one-second window is written once
the **watermark** has passed it. The watermark is the newest event time seen
minus 30 seconds; a message that arrives later than that is left out of its
window's aggregate.

---

## The tables

### bronze/kafka_events_sample

One Kafka record in 100, unchanged. The choice is a hash of topic, partition
and offset, so a rerun keeps exactly the same records.

| Column | Meaning |
|--------|---------|
| `topic`, `kafka_partition`, `kafka_offset` | Where the record came from |
| `kafka_ts` | Kafka timestamp |
| `key`, `value` | The record as the server published it (JSON) |
| `ingest_ts` | When Spark wrote it |
| `event_date` | Partition column |

### gold/chain_delay_1s

One row per second, chain, gateway and sensor type.

| Column | Meaning |
|--------|---------|
| `second`, `chain`, `gateway_id`, `sensor_type` | Group |
| `messages` | Messages the server received in that second |
| `chain_delay_mean_s`, `chain_delay_p50_p95_p99_s`, `chain_delay_max_s` | Gateway transmit to server receive |
| `e2e_delay_mean_s`, `e2e_delay_p50_p95_p99_s`, `e2e_delay_max_s` | Reading created to server receive (includes the gateway queue) |

### gold/vnf_hop_1s

One row per second, chain and VNF.

| Column | Meaning |
|--------|---------|
| `second`, `chain`, `hop_index`, `vnf` | Group (`hop_index` is the VNF's position in the chain) |
| `messages` | Messages that passed the VNF |
| `processing_mean_s`, `processing_p95_s`, `processing_max_s` | Time inside the VNF (one node's clock) |
| `transit_mean_s`, `transit_p95_s`, `transit_max_s` | Previous VNF's send (or the gateway's transmit) to this VNF's receive (two nodes' clocks) |

Percentiles use `percentile_approx` with accuracy 10,000.

---

## The application

`pipeline/spark/jobs/lakehouse_ingest.py` runs three streaming queries in one
Spark application. Each query reads Kafka on its own and keeps its own
checkpoint (`_checkpoints/<table>`), which records the Kafka offsets of every
finished micro-batch. With the Delta commit this gives exactly-once writes: a
restart continues where the last commit ended, without loss or duplicates.

| Setting | Value | Meaning |
|---------|-------|---------|
| `TRIGGER` | 1 minute | A micro-batch every minute |
| `MAX_OFFSETS_PER_TRIGGER` | 5,000,000 | Upper bound of records per micro-batch |
| `SAMPLE_RATE` | 1000 | Bronze keeps 1 in 1,000 records |
| `WATERMARK` | 30 seconds | Late-arrival allowance for the gold windows |
| `STARTING_OFFSETS` | latest | First start only; later starts use the checkpoints |
| `SPARK_MASTER` | local[2] | Spark in one process with 2 cores |

Parquet files are compressed with zstd. `failOnDataLoss` is off: if the
application is down for longer than Kafka's 1 hour retention, it logs the gap
and continues.

### Versions

| Component | Version | Note |
|-----------|---------|------|
| Apache Spark | 4.1.1 | Docker Official Image `spark:4.1.1-java21-python3`; Databricks Runtime 18.2 runs Spark 4.1.0 |
| Delta Lake | 4.4.0 | `io.delta:delta-spark_4.1_2.13`, built for Spark 4.1 |
| Kafka source | 4.1.1 | `org.apache.spark:spark-sql-kafka-0-10_2.13`, same version as Spark |

The image (`pipeline/spark/Dockerfile`) downloads the Delta and Kafka jars with
Maven at build time (`pipeline/spark/pom.xml`) and adds only those that Spark
does not already ship, so no library is on the classpath twice.

---

## Storage

Phase 4 adds two local persistent volumes on Cinder volumes
(`infra/helm/iot-vnf-platform/templates/storage/local-volumes.yaml`, storage class `local-storage` from Phase 3):

| Node | Mount | Used by | Size |
|------|-------|---------|------|
| tool-node-1 | `/mnt/lakehouse` | Delta tables (`pv-lakehouse`) | 20 GB |
| edge-node | `/mnt/kafka` | Kafka broker (`pv-kafka`) | 20 GB |

A local PV is tied to one node; `WaitForFirstConsumer` makes the scheduler
place the pod on that node. The Spark container runs as uid 185, so the mount
is owned by `185:185`.

### Measured growth

With the first settings (a micro-batch every 30 s, bronze 1 in 100), measured
over 10 hours at 6,000 to 7,000 messages per second:

| Table | Growth |
|-------|--------|
| Bronze sample | about 39 MB per hour |
| Gold (both tables) | about 14 MB per hour |

That counted only the data. After four days the Delta log had grown larger
than the gold data:

| Table | Data | Delta log (`_delta_log`) |
|-------|------|--------------------------|
| Bronze sample | 3.8 GB | 2.1 GB |
| `chain_delay_1s` | 375 MB | 2.3 GB |
| `vnf_hop_1s` | 308 MB | 2.4 GB |

Every commit (2,880 a day per table at 30 s) adds a log file, every 10th
commit a checkpoint that lists all data files of the table, and Delta keeps
the log 30 days by default. The log only serves time travel, which is not
used. The settings were therefore changed on 2026-12-17 and the tables
restarted empty:

- a micro-batch every minute: half the commits and files. A 5-minute batch
  was tried first and lost data: Kafka keeps only a few minutes per
  partition (`retention.bytes`), and the batch read offsets Kafka had
  already deleted;
- the log kept 1 day (`delta.logRetentionDuration`) and a checkpoint every
  100 commits instead of 10 (`delta.checkpointInterval`), set for new tables;
- bronze 1 in 1,000, so that one month fits the 20 GB volume: about 3 GB
  bronze, 10 GB gold delays and 1 GB of 1 s measurements.

---

## Export of the 1 s measurements from Prometheus

Prometheus (Phase 3) keeps 7 days. A CronJob (`prometheus-export`, minute 7 of
every hour, UTC) copies the per-second VNF measurements into
`gold/vnf_measurements_1s` for long-term storage and forecasting. It exports
every whole hour of the last 24 that is not yet in the table; rewriting an
hour replaces it (Delta `replaceWhere`), so reruns never duplicate rows.

One row per second and VNF:

| Column | Source |
|--------|--------|
| `cpu_cores`, `cpu_throttled_share` | cAdvisor, `irate` over the last two samples |
| `memory_working_set_bytes`, `memory_limit_bytes` | cAdvisor, kube-state-metrics |
| `messages_per_s`, `dropped_per_s`, `ingress_bytes_per_s`, `egress_bytes_per_s`, `udp_rcvbuf_errors_per_s` | VNF metrics, `irate`, summed over the 4 worker processes |
| `processing_delay_mean_s`, `processing_delay_p95_s` | VNF histogram, 10 s window |
| `queue_depth_bytes` | VNF metric `vnf_queue_depth` (kernel receive buffer in use) |
| `net_rx_bytes_per_s`, `net_tx_bytes_per_s`, `net_rx_packets_per_s`, `net_tx_packets_per_s`, `net_rx_dropped_per_s`, `net_tx_dropped_per_s` | cAdvisor, pod network, `irate` |
| `cpu_request_cores`, `cpu_limit_cores`, `memory_request_bytes` | kube-state-metrics |
| `replicas_desired`, `replicas_available` | kube-state-metrics, deployment |
| `restarts_total` | kube-state-metrics; cumulative per running pod |
| `last_oom_kill_ts` | kube-state-metrics: time of the container's last stop if it was an OOM kill; dbt sets `oom_killed` = 1 in that second of `fct_vnf_second`. Until 2026-12-23 the column was `oom_events_total` (kubelet), which stayed 0 because the restarted container's counter starts at 0 |
| `second`, `hour`, `event_date`, `vnf` | Keys and partition |

Values Prometheus does not have for a second stay null. The table starts at
2026-12-17 19:00 UTC, the first hour with every column: earlier hours lacked
the VNF queue depth and pod network and were deleted. `START_HOUR` keeps the
export from writing them again. New columns are added with Delta
`mergeSchema`. While a pod is replaced, usage
is summed over the old and new pod and configured values take the larger. Measured: the first
run exported 24 hours in 11 minutes, 21,600 rows per hour (3,600 s x 6 VNFs).
The table is a cleaned per-second record rather than a summary, so strictly it
belongs to the silver layer; Phase 5 moves it there.

Files: `pipeline/spark/jobs/prometheus_export.py`,
`infra/helm/iot-vnf-platform/templates/lakehouse/prometheus-export.yaml`.

---

## Changes to the simulator

Two faults found while running this phase are fixed in
`edge/iot-simulator`:

- **A dead part now stops the pod.** `main.py` checks its gateway processes
  every 5 s and each gateway checks its producer processes and scheduler
  thread. If one has died, the simulator logs the exit code and exits, so
  Kubernetes restarts the pod. Before, the pod kept the status Running while
  sending nothing.
- **The Kafka client buffer fits the pod's memory.** Each producer buffers at
  most 100,000 messages (about 50 MB measured) while Kafka is unreachable.
  With 500,000 (about 220 MB each) the four producers and the gateway queue
  exceeded the 1.5 GiB limit and the kernel killed the gateway.
- **Lost readings are counted.** The TX log line ends with
  `Kafka lost: {...}`: readings dropped because the buffer was full, and
  readings whose delivery failed.

---

## Deviations register

| Area | Real world | Testbed | Why | Effect on results |
|------|-----------|---------|-----|-------------------|
| Spark deployment | A Spark cluster (Databricks, Spark on Kubernetes, YARN) | One pod, local mode, 2 cores | One node with spare capacity | Throughput limited to one pod; at the current rate it uses its full 2-core limit |
| Table storage | Object storage (S3, ADLS), replicated | One local volume on one node, no replication | No object store in the testbed | Losing the volume loses the tables |
| Raw data | Bronze keeps every record | Bronze keeps 1 in 1,000 | Full rate grew 5.3 GB/h on a 20 GB volume; 1 in 100 would be about 28 GB per month | Per-message analysis only on the sample; counts and delay statistics cover every message |
| Silver layer | Cleaned per-record table | Not stored | Same disk budget | Parsing and validation happen inside the gold queries |
| Late data | Watermark chosen per use case | 30 s | Messages arrive within seconds | Messages later than 30 s are left out of their window |
| Cross-node delays | Hardware timestamps or PTP | `transit_*` and `chain_delay` use clocks on two nodes, synchronised by NTP | No PTP in the cloud | About 1 ms uncertainty; `processing_*` is unaffected |
| Per-second rates (export) | `rate` over minutes | `irate` over the last two 1 s samples | 1 s resolution | Noisier values; delays use a 10 s window |
| Kafka retention | Days | 1 hour | Kafka is a short buffer in front of the lakehouse | An outage of the application longer than 1 hour loses data |
| Gateway buffer | Store-and-forward, sized by the vendor | 100,000 messages per producer, about 30 s of Kafka outage | Pod memory limit | Longer Kafka outages drop readings (counted) |

---

## Tests

`.github/workflows/spark-lakehouse-test.yml` runs on every change to
`pipeline/spark/`:

| Step | Checks |
|------|--------|
| `pipeline/spark/tests/test_transforms.py` | On static data: the sample is about 1% and the same on every run; every message is counted; known processing and transit delays come out exactly |
| Build | The image builds and its jars resolve |
| Run against Kafka | One Kafka broker (KRaft), 2 × 10,000 messages from `tests/make_messages.py`, the application runs twice (the second run is a restart with no new data) |
| `pipeline/spark/tests/check_lakehouse.py` | Bronze holds exactly the expected sample, each record once; every gold row written has the exact message count, no duplicates, and at least half of the windows are present |

With a run-once trigger Spark writes a window only two micro-batches after the
watermark has passed it, so the CI run cannot produce every window; on the
cluster the application runs continuously and writes them all.

The same workflow tests the Prometheus export: unit tests against a small
fake Prometheus (`tests/fake_prometheus.py`, `tests/test_prometheus_export.py`),
then three runs of the job into Delta (one hour, the same hour again, the two
latest hours) and `tests/check_prometheus_export.py`, which requires exactly
3 hours x 3 VNFs x 3,600 rows, no duplicates and no empty values.

`.github/workflows/firewall-nft-test.yml` also runs
`edge/iot-simulator/tests/test_supervision.py`: the simulator must exit when
a producer or a gateway dies.

---

## Build and deploy

CI builds and pushes the image (`ghcr.io/mld-rafiee/iot-vnf-platform/spark-lakehouse`)
after the checks pass. ArgoCD deploys `infra/helm/iot-vnf-platform/templates/lakehouse/` and `infra/helm/iot-vnf-platform/templates/storage/`
from `develop`.

Prepare the volume on `tool-node-1` once:

```bash
sudo mkdir -p /mnt/lakehouse
# /etc/fstab: LABEL=<volume label> /mnt/lakehouse ext4 defaults,nofail 0 2
sudo mount /mnt/lakehouse
sudo systemctl daemon-reload
sudo chown 185:185 /mnt/lakehouse
```

## Verify

```bash
# The application is running on tool-node-1
kubectl -n lakehouse get pods -o wide

# One progress line per query per minute: rows, rates, micro-batch duration
kubectl -n lakehouse logs deploy/lakehouse-ingest --tail=9 | grep query

# How far behind Kafka each query is: last offsets per query ...
ssh tool-node-1 'for q in gold/chain_delay_1s gold/vnf_hop_1s bronze/kafka_events_sample; do
  d=/mnt/lakehouse/lakehouse/_checkpoints/$q/offsets
  echo "$q: $(sudo tail -1 $d/$(sudo ls $d | sort -n | tail -1))"; done'
# ... compared with the newest offsets in Kafka
kubectl -n kafka exec iot-kafka-dual-role-0 -- /opt/kafka/bin/kafka-get-offsets.sh \
  --bootstrap-server localhost:9092 --topic sfc1-egress

# Table sizes and the Delta commit log
ssh tool-node-1 'sudo du -sh /mnt/lakehouse/lakehouse/bronze /mnt/lakehouse/lakehouse/gold'
ssh tool-node-1 'sudo ls /mnt/lakehouse/lakehouse/gold/chain_delay_1s/_delta_log | tail -3'

# Prometheus export runs and their output
kubectl -n lakehouse get jobs
kubectl -n lakehouse logs job/<job name> | grep '"hour"'

# Describe a table (rows per hour, empty values per column)
kubectl -n lakehouse run delta-check --rm -i --restart=Never \
  --image=ghcr.io/mld-rafiee/iot-vnf-platform/spark-lakehouse:latest --overrides='{"spec":{
  "nodeSelector":{"kubernetes.io/hostname":"tool-node-1"},"securityContext":{"runAsUser":185},
  "containers":[{"name":"delta-check","image":"ghcr.io/mld-rafiee/iot-vnf-platform/spark-lakehouse:latest",
  "command":["/opt/spark/bin/spark-submit","/opt/jobs/describe_table.py","/data/lakehouse/gold/vnf_measurements_1s"],
  "volumeMounts":[{"name":"data","mountPath":"/data"}]}],
  "volumes":[{"name":"data","persistentVolumeClaim":{"claimName":"lakehouse-data"}}]}}'
```
