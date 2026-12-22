# Phase 3: Monitoring (Prometheus + Grafana, 1 s measurements)

## Status: Complete ✅

## Overview

Phase 3 makes the platform observable at one-second resolution, the
resolution needed for resource forecasting and autoscaling research.

Monitoring comes before the data platform (Phase 4) on purpose. In
production practice it is the base everything else relies on: Google's SRE
book puts monitoring at the bottom of its service reliability hierarchy, and
in NFV and 5G management (ETSI GS NFV-IFA 027, 3GPP TS 28.550) collecting
performance measurements is part of running every network function. The data
platform then consumes those measurements.

```text
VNFs (4 worker processes each) ─┐
IoT server ─────────────────────┤  every 1 s
node-exporter (every node) ─────┤
cAdvisor DaemonSet (every node) ┘
                                 ▼
               Prometheus on master (7 days) ──► Grafana dashboards
                                 │
                                 ▼ Phase 4 exports them to Delta Lake (long term, ML)
```

By the end of this phase you have:

- Prometheus, Grafana, node-exporter and kube-state-metrics, installed by
  ArgoCD from the kube-prometheus-stack Helm chart
- Per-container CPU, memory and throttling updated every second
- Two Grafana dashboards: VNF performance metrics (1 s) and platform health
- Local persistent volumes (storage class `local-storage`), the first one for Prometheus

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
| `infra/helm/iot-vnf-platform/templates/argocd/kube-prometheus-stack.yaml` | ArgoCD Application: chart + values from this repository |
| `infra/helm/monitoring/kube-prometheus-stack-values.yaml` | Settings that differ from the chart defaults |
| `infra/helm/iot-vnf-platform/templates/monitoring/podmonitors.yaml` | VNFs and IoT server, every 1 s |
| `infra/helm/iot-vnf-platform/templates/monitoring/cadvisor.yaml` | cAdvisor DaemonSet and its PodMonitor |
| `monitoring/grafana/build_dashboards.py` | Generates `infra/helm/iot-vnf-platform/files/dashboards.yaml` and `queries.txt` |
| `infra/helm/iot-vnf-platform/templates/storage/local-volumes.yaml` | Storage class `local-storage` and the local persistent volumes |

### Notes on the configuration

- **Server-side apply.** The chart's CRDs are larger than the 262,144-byte
  annotation that client-side apply stores, so the ArgoCD Application uses
  `ServerSideApply=true`.
- **Worker processes.** Each VNF pod runs 4 worker processes with their own
  metrics port. Their `vnf` label is `<vnf>-w0` to `<vnf>-w3`; dashboards and
  the export strip the suffix and sum per VNF. UDP counters and the input queue
  depth are per pod and reported by `-w0` only.
- **cAdvisor labels.** The PodMonitor keeps the series of named containers
  and the network series of each pod's pause container, which holds the pod's
  network namespace (they have `container=""`). It drops the node's root
  cgroup and the pause container's CPU and memory, and rewrites the labels to
  `namespace`, `pod`, `container`, `node`. Query them with
  `job="cadvisor-1s"`. From the kubelet's own cAdvisor (10 s) only
  `container_oom_events_total` is kept.
- **What is stored.** Only the 101 performance metrics of
  [`docs/measurement-catalog.md`](../measurement-catalog.md), which include
  every metric the dashboards and the export use. Each scrape job has a keep
  rule on the metric name (chart values, `podmonitors.yaml`, `cadvisor.yaml`).
  Not stored: the self-monitoring of Grafana, Prometheus, the operator and
  CoreDNS, kubelet probes, Python runtime metrics of the VNFs, and the rest of
  the kubelet, API server, kube-state-metrics and node-exporter metrics. The
  chart's default rules and dashboards rely on those, so they are switched
  off. Before this filter Prometheus held about 2,900 metric names.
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

## Storage

Prometheus keeps its data on a local persistent volume: a 30 GB Cinder volume
attached to master and mounted at `/mnt/prometheus` (`pv-prometheus`, storage
class `local-storage`, no dynamic provisioning, `WaitForFirstConsumer`,
`Retain`). A local volume is tied to one node, so the scheduler places
Prometheus on master. Prometheus runs as uid 1000, group 2000.

```bash
# On master, once
sudo mkdir -p /mnt/prometheus
# /etc/fstab: LABEL=<volume label> /mnt/prometheus ext4 defaults,nofail 0 2
sudo mount /mnt/prometheus && sudo systemctl daemon-reload
sudo chown 1000:2000 /mnt/prometheus
```

---

## Measured cost

| Item | Value |
|------|-------|
| cAdvisor CPU per node | 0.03 to 0.11 cores |
| node-exporter CPU per node | 0.01 to 0.04 cores |
| Prometheus CPU | about 0.13 cores (before cAdvisor) |
| Time series | about 73,000 (before the keep rules) |
| Samples stored | about 13,000 per second (before cAdvisor and the keep rules) |

---

## Deviations register

| Area | Real world | Testbed | Why | Effect on results |
|------|-----------|---------|-----|-------------------|
| Prometheus availability | Two replicas or a long-term store (Thanos, Mimir) | One replica, local volume, 7 days | Single-node testbed | Losing master's volume loses up to 7 days (Phase 4 exports them hourly) |
| Alerting | Alertmanager with receivers | Rules evaluated, no Alertmanager | No receiver configured | Alerts visible only in the Prometheus UI |
| Control-plane monitors | Scrape controller manager, scheduler, etcd | Disabled | kubeadm binds them to localhost | etcd health seen through the API server's request durations |
| Container resource data | kubelet cAdvisor (10 to 15 s) | Standalone cAdvisor, 500 ms housekeeping | 1 s research resolution | 0.03 to 0.11 cores per node; on nodes with about 16 containers cAdvisor is briefly throttled at 500m (VNF nodes: 0) |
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

```
