# Phase 4: Monitoring (Prometheus + Grafana, 1 s measurements)

## Status: Complete ✅

## Overview

Phase 4 makes the platform observable at one-second resolution, the
resolution needed for resource forecasting and autoscaling research.

```text
VNFs (4 worker processes each) ─┐
IoT server ─────────────────────┤  every 1 s
node-exporter (every node) ─────┤
cAdvisor DaemonSet (every node) ┘
                                 ▼
               Prometheus on master (7 days) ──► Grafana dashboards
                                 │
                                 ▼ hourly CronJob
               Delta table gold/vnf_measurements_1s (long term, ML)
```

By the end of this phase you have:

- Prometheus, Grafana, node-exporter and kube-state-metrics, installed by
  ArgoCD from the kube-prometheus-stack Helm chart
- Per-container CPU, memory and throttling updated every second
- Two Grafana dashboards: VNF performance metrics (1 s) and platform health
- An hourly export of the per-second VNF measurements into Delta Lake

---

## Background

### Scraping and storage

Prometheus **scrapes**: every interval it reads the current value of each
metric from an HTTP endpoint and stores it as a time series in its own
storage engine (TSDB) on local disk. A value can only be as fresh as the
source updates it, so the scrape interval and the source's own update
interval both matter.

### Why a standalone cAdvisor

Per-container resource measurements come from **cAdvisor**. The kubelet has
one built in, but it updates every 10 s or more (housekeeping interval 10 s,
plus back-off and jitter). Measured on worker-3: reading the kubelet's DPI
CPU counter every second for 23 s returned one new value; the counter jumped
by 25.2 CPU-seconds in a single step. Kubernetes' own node resource tests use
a separate cAdvisor with a short housekeeping interval for the same reason.

This phase runs cAdvisor as a DaemonSet with a 500 ms housekeeping interval.
cAdvisor adds a random jitter of up to one interval, so 1 s produced a new
value only every 1 to 2 s (37 to 39 changes per minute, measured); 500 ms gives
58 to 59 changes per minute, a fresh value at every 1 s scrape.

---

## Components

| Component | Where | Interval |
|-----------|-------|----------|
| Prometheus (chart 94.2.2) | master, 27 GB local volume | 7 days / 24 GB retention |
| Grafana | master | dashboards from git |
| Prometheus Operator, kube-state-metrics | master | kube-state-metrics 30 s |
| node-exporter | every node | 1 s |
| cAdvisor 0.61.1 (standalone) | every node | 500 ms housekeeping, scraped every 1 s |
| VNF metrics | 6 VNF pods, ports `metrics-w0` to `metrics-w3` | 1 s |
| IoT server metrics | ports `metrics-w0`, `metrics-w1` | 1 s |
| kubelet (incl. built-in cAdvisor) | every node | 10 s |

Everything except the per-node exporters runs on master (8 vCPU, 16 GB): the
VNF workers have 1 to 4 vCPU and their CPU is what experiments measure.

### Files

| File | Content |
|------|---------|
| `k8s/monitoring/kube-prometheus-stack.yaml` | ArgoCD Application: chart + values from this repository |
| `infra/helm/monitoring/kube-prometheus-stack-values.yaml` | Settings that differ from the chart defaults |
| `k8s/monitoring/podmonitors.yaml` | VNFs and IoT server, every 1 s |
| `k8s/monitoring/cadvisor.yaml` | cAdvisor DaemonSet and its PodMonitor |
| `monitoring/grafana/build_dashboards.py` | Generates `k8s/monitoring/dashboards.yaml` and `queries.txt` |
| `pipeline/spark/jobs/prometheus_export.py`, `k8s/lakehouse/prometheus-export.yaml` | Hourly export to Delta |

### Notes on the configuration

- **Server-side apply.** The chart's CRDs are larger than the 262,144-byte
  annotation that client-side apply stores, so the ArgoCD Application uses
  `ServerSideApply=true`.
- **Worker processes.** Each VNF pod runs 4 worker processes with their own
  metrics port. Their `vnf` label is `<vnf>-w0` to `<vnf>-w3`; dashboards and
  the export strip the suffix and sum per VNF. UDP counters are per pod and
  reported by `-w0` only.
- **cAdvisor labels.** The PodMonitor keeps only series of a named container
  (dropping the node's root cgroup and each pod's pause container) and
  rewrites them to `namespace`, `pod`, `container`, `node`. Query them with
  `job="cadvisor-1s"`; the kubelet's 10 s data has the same metric names under
  `job="kubelet"`.
- **Prometheus 3 label values.** Histogram bucket labels are written as
  `le="1.0"`, not `le="1"`.

---

## Dashboards

| Dashboard | Panels |
|-----------|--------|
| VNF performance metrics (1 s) | CPU, CPU throttled share, memory working set, memory / limit; messages processed and dropped per second, ingress throughput, UDP receive buffer errors; processing delay p95, chain delay p95 |
| Platform health | Node CPU and memory; etcd requests within 1 s, master root disk busy, I/O stall, container restarts; CPU and memory / limit of platform pods; Prometheus series and disk use |

Edit `monitoring/grafana/build_dashboards.py` and run it; Grafana loads every
ConfigMap labelled `grafana_dashboard: "1"`.

---

## Export to Delta Lake

A CronJob (`prometheus-export`, minute 7 of every hour, UTC) exports every
whole hour of the last 24 that is not yet in `gold/vnf_measurements_1s`.
Rewriting an hour replaces it (Delta `replaceWhere`), so reruns never
duplicate rows.

One row per second and VNF:

| Column | Source |
|--------|--------|
| `cpu_cores`, `cpu_throttled_share` | cAdvisor, `irate` over the last two samples |
| `memory_working_set_bytes`, `memory_limit_bytes` | cAdvisor, kube-state-metrics |
| `messages_per_s`, `dropped_per_s`, `ingress_bytes_per_s`, `egress_bytes_per_s`, `udp_rcvbuf_errors_per_s` | VNF metrics, `irate`, summed over worker processes |
| `processing_delay_mean_s`, `processing_delay_p95_s` | VNF histogram, 10 s window |
| `second`, `hour`, `event_date`, `vnf` | Keys and partition |

Values Prometheus does not have for a second stay null. Measured: the first
run exported 24 hours in 11 minutes, 21,600 rows per hour (3,600 s x 6 VNFs).

---

## Measured cost

| Item | Value |
|------|-------|
| cAdvisor CPU per node | 0.03 to 0.11 cores |
| node-exporter CPU per node | 0.01 to 0.04 cores |
| Prometheus CPU | about 0.13 cores (before cAdvisor) |
| Time series | about 73,000 |
| Samples stored | about 13,000 per second (before cAdvisor) |

---

## Deviations register

| Area | Real world | Testbed | Why | Effect on results |
|------|-----------|---------|-----|-------------------|
| Prometheus availability | Two replicas or a long-term store (Thanos, Mimir) | One replica, local volume, 7 days | Single-node testbed | Losing master's volume loses the last 7 days not yet exported |
| Alerting | Alertmanager with receivers | Rules evaluated, no Alertmanager | No receiver configured | Alerts visible only in the Prometheus UI |
| Control-plane monitors | Scrape controller manager, scheduler, etcd | Disabled | kubeadm binds them to localhost | etcd health seen through the API server's request durations |
| Container resource data | kubelet cAdvisor (10 to 15 s) | Standalone cAdvisor, 500 ms housekeeping | 1 s research resolution | 0.03 to 0.11 cores per node; on nodes with about 16 containers cAdvisor is briefly throttled at 500m (VNF nodes: 0) |
| Per-second rates | `rate` over minutes | `irate` over the last two 1 s samples | 1 s resolution | Noisier values; delays use a 10 s window |
| etcd storage | Dedicated SSD | Root disk on spinning-disk cloud storage (NREC offers no SSD to this project) | Platform limit | During bursts of cluster activity the root disk saturates, etcd writes take seconds, and controllers restart; in calm periods 99.5 % of etcd requests finish within 1 s |

---

## Verify

```bash
# Prometheus UI (Status > Target health shows every scrape target)
kubectl -n monitoring port-forward svc/kube-prometheus-stack-prometheus 9090:9090
# Grafana (user admin, password from the grafana-admin secret)
kubectl -n monitoring port-forward svc/kube-prometheus-stack-grafana 3000:80

# cAdvisor really updates every second: about 59 changes per minute
curl -s localhost:9090/api/v1/query --data-urlencode \
  'query=avg by (node) (changes(container_cpu_usage_seconds_total{job="cadvisor-1s",namespace="vnf"}[1m]))'

# Export runs and their output
kubectl -n lakehouse get jobs
kubectl -n lakehouse logs job/<job name> | grep '"hour"'

# Describe the exported table (rows per hour, empty values per column)
kubectl -n lakehouse run delta-check --rm -i --restart=Never \
  --image=ghcr.io/mld-rafiee/iot-vnf-platform/spark-lakehouse:latest --overrides='{"spec":{
  "nodeSelector":{"kubernetes.io/hostname":"tool-node-1"},"securityContext":{"runAsUser":185},
  "containers":[{"name":"delta-check","image":"ghcr.io/mld-rafiee/iot-vnf-platform/spark-lakehouse:latest",
  "command":["/opt/spark/bin/spark-submit","/opt/jobs/describe_table.py","/data/lakehouse/gold/vnf_measurements_1s"],
  "volumeMounts":[{"name":"data","mountPath":"/data"}]}],
  "volumes":[{"name":"data","persistentVolumeClaim":{"claimName":"lakehouse-data"}}]}}'
```
