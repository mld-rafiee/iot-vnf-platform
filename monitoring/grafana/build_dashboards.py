"""Builds the Grafana dashboards as ConfigMaps for the Grafana sidecar.

Run:  python3 monitoring/grafana/build_dashboards.py
Writes infra/helm/iot-vnf-platform/files/dashboards.yaml (dashboards) and
monitoring/grafana/queries.txt (every query, one per line, for checking them
against Prometheus). Edit this file, not the generated ones.

Grafana loads every ConfigMap labelled grafana_dashboard="1" (chart default).
Datasource uid "prometheus" is the one kube-prometheus-stack provisions.
"""
import json
import os

DS = {"type": "prometheus", "uid": "prometheus"}
VNF_RES = 'job="cadvisor-1s",namespace="vnf"'
HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.join(HERE, "..", "..")


class Board:
    def __init__(self, uid, title, refresh="5s", time_from="now-15m"):
        self.uid, self.title, self.refresh, self.time_from = uid, title, refresh, time_from
        self.panels, self.y, self.x, self.id = [], 0, 0, 1

    def row(self, title):
        if self.x:
            self.y, self.x = self.y + 8, 0
        self.panels.append({"type": "row", "title": title, "collapsed": False, "id": self.id,
                            "gridPos": {"h": 1, "w": 24, "x": 0, "y": self.y}, "panels": []})
        self.id += 1
        self.y += 1

    def ts(self, title, exprs, unit="short", desc=""):
        """Time series panel, two per row. exprs: list of (expr, legend)."""
        self.panels.append({
            "type": "timeseries", "title": title, "description": desc, "id": self.id,
            "datasource": DS, "gridPos": {"h": 8, "w": 12, "x": self.x, "y": self.y},
            "fieldConfig": {"defaults": {"unit": unit}, "overrides": []},
            "options": {"legend": {"displayMode": "list", "placement": "bottom"},
                        "tooltip": {"mode": "multi", "sort": "desc"}},
            "targets": [{"datasource": DS, "expr": e, "legendFormat": l, "refId": chr(65 + i)}
                        for i, (e, l) in enumerate(exprs)],
        })
        self.id += 1
        self.x = 12 if self.x == 0 else 0
        if self.x == 0:
            self.y += 8

    def json(self):
        return {"uid": self.uid, "title": self.title, "tags": ["iot-vnf-platform"],
                "schemaVersion": 39, "editable": False, "refresh": self.refresh,
                "time": {"from": self.time_from, "to": "now"}, "timezone": "browser",
                "templating": {"list": []}, "panels": self.panels}

    def queries(self):
        return [t["expr"] for p in self.panels for t in p.get("targets", [])]


# ---- VNF performance metrics (1 s) ----
v = Board("vnf-1s", "VNF performance metrics (1 s)")
v.row("Resources per VNF (standalone cAdvisor, 1 s)")
v.ts("CPU (cores)", [(f'sum by (pod) (rate(container_cpu_usage_seconds_total{{{VNF_RES}}}[5s]))', "{{pod}}")],
     desc="CPU time per second, 5 s window.")
v.ts("CPU throttled (share of periods)", [(
    f'sum by (pod) (rate(container_cpu_cfs_throttled_periods_total{{{VNF_RES}}}[5s]))'
    f' / sum by (pod) (rate(container_cpu_cfs_periods_total{{{VNF_RES}}}[5s]))', "{{pod}}")],
     unit="percentunit", desc="Share of 100 ms CFS periods in which the container hit its CPU limit.")
v.ts("Memory working set", [(f'sum by (pod) (container_memory_working_set_bytes{{{VNF_RES}}})', "{{pod}}")],
     unit="bytes", desc="The value the kernel's OOM killer compares with the limit.")
v.ts("Memory working set / limit", [(
    f'sum by (pod) (container_memory_working_set_bytes{{{VNF_RES}}})'
    ' / sum by (pod) (kube_pod_container_resource_limits{namespace="vnf",resource="memory"})', "{{pod}}")],
     unit="percentunit", desc="1.0 = OOM kill.")
v.row("Traffic (VNF metrics, sum of 4 workers)")
v.ts("Messages processed per second", [('sum by (vnf) (rate(vnf_messages_processed_total[5s]))', "{{vnf}}")],
     unit="ops")
v.ts("Messages dropped per second", [('sum by (vnf, reason) (rate(vnf_messages_dropped_total[5s]))',
                                      "{{vnf}} {{reason}}")], unit="ops")
v.ts("Ingress throughput", [('sum by (vnf) (rate(vnf_bytes_ingress_total[5s])) * 8', "{{vnf}}")], unit="bps")
v.ts("UDP receive buffer errors per second",
     [('sum by (vnf) (rate(vnf_udp_rcvbuf_errors_total[5s]))', "{{vnf}}")], unit="ops",
     desc="Datagrams the kernel dropped because the socket buffer was full.")
v.row("Delay")
v.ts("VNF processing delay p95", [(
    'histogram_quantile(0.95, sum by (vnf, le) (rate(vnf_processing_delay_seconds_bucket[10s])))', "{{vnf}}")],
     unit="s")
v.ts("Chain delay p95 (gateway to server)", [(
    'histogram_quantile(0.95, sum by (sfc, le) (rate(server_chain_delay_seconds_bucket[10s])))', "{{sfc}}")],
     unit="s")

# ---- Platform health ----
h = Board("platform-health", "Platform health", refresh="30s", time_from="now-6h")
h.row("Nodes")
h.ts("Node CPU in use (cores)", [('sum by (instance) (rate(node_cpu_seconds_total{mode!="idle"}[1m]))',
                                  "{{instance}}")])
h.ts("Node memory available", [('node_memory_MemAvailable_bytes', "{{instance}}")], unit="bytes")
h.row("Control plane")
h.ts("etcd requests finished within 1 s", [(
    'sum(rate(etcd_request_duration_seconds_bucket{le="1.0"}[5m])) / sum(rate(etcd_request_duration_seconds_count[5m]))',
    "within 1 s")], unit="percentunit", desc="Measured by the API server.")
h.ts("master root disk busy", [('rate(node_disk_io_time_seconds_total{instance="158.39.74.183:9100",device="sda"}[1m])',
                                "sda")], unit="percentunit", desc="etcd's disk. Bursts stall the control plane.")
h.ts("Container restarts (last 1 h)", [(
    'sum by (namespace, pod) (increase(kube_pod_container_status_restarts_total[1h])) > 0', "{{namespace}}/{{pod}}")])
h.ts("Disk I/O stall on master", [('rate(node_pressure_io_stalled_seconds_total{instance="158.39.74.183:9100"}[1m])',
                                   "all tasks stalled")], unit="percentunit")
h.row("Platform workloads (cAdvisor 1 s)")
h.ts("CPU (cores)", [(
    'sum by (namespace, pod) (rate(container_cpu_usage_seconds_total{job="cadvisor-1s",namespace=~"lakehouse|ingest|iot|kafka|monitoring"}[1m]))',
    "{{namespace}}/{{pod}}")])
h.ts("Memory working set / limit", [(
    'sum by (namespace, pod) (container_memory_working_set_bytes{job="cadvisor-1s",namespace=~"lakehouse|ingest|iot|kafka"})'
    ' / sum by (namespace, pod) (kube_pod_container_resource_limits{namespace=~"lakehouse|ingest|iot|kafka",resource="memory"})',
    "{{namespace}}/{{pod}}")], unit="percentunit")
h.ts("Prometheus time series", [('prometheus_tsdb_head_series', "series")])
h.ts("Prometheus disk use", [('prometheus_tsdb_storage_blocks_bytes + prometheus_tsdb_wal_storage_size_bytes',
                              "blocks + WAL")], unit="bytes")

boards = [v, h]
docs = []
for b in boards:
    docs.append(
        "apiVersion: v1\nkind: ConfigMap\nmetadata:\n"
        f"  name: dashboard-{b.uid}\n  namespace: monitoring\n"
        '  labels:\n    grafana_dashboard: "1"\n'
        f"data:\n  {b.uid}.json: |-\n"
        + "\n".join("    " + line for line in json.dumps(b.json(), indent=1).splitlines()))
header = "# GENERATED by monitoring/grafana/build_dashboards.py - edit that file, not this one.\n"
with open(os.path.join(ROOT, "infra", "helm", "iot-vnf-platform", "files", "dashboards.yaml"), "w") as f:
    f.write(header + "\n---\n".join(docs) + "\n")
with open(os.path.join(HERE, "queries.txt"), "w") as f:
    f.write("\n".join(q for b in boards for q in b.queries()) + "\n")
print(f"{len(boards)} dashboards, {sum(len(b.queries()) for b in boards)} queries")
