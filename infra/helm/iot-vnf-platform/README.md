# iot-vnf-platform Helm chart

Installs the whole platform: the six VNFs (two service chains), the IoT server, the IoT
simulator, the Kafka cluster and topics, the lakehouse jobs (Spark ingest, Prometheus
export, Databricks push), Kafbat UI, and the monitoring resources (cAdvisor, PodMonitors,
data-quality rules, Grafana dashboards).

```bash
helm install iot-vnf-platform infra/helm/iot-vnf-platform -f my-values.yaml
```

`ci/kind/install.sh` does all steps below (prerequisites, secrets, chart) on a new kind cluster, or with
`SKIP_KIND=1` on the current cluster; `ci/kind/check.sh` then checks that the platform works.
The workflow `.github/workflows/platform-kind-test.yml` runs both on every chart change.

## Requirements

| What | Version used | Why |
|---|---|---|
| Kubernetes | 1.37 | in-place pod resize (GA since 1.35) |
| Linux nodes with cgroup v2 | | the VNFs' resource limits and performance metrics |
| A CNI (Calico used) | | pod networking |
| [Strimzi](https://strimzi.io) operator 1.3.1, watching namespace `kafka` | Kafka 4.3.2 (KRaft) | the `Kafka`, `KafkaNodePool`, `KafkaTopic` resources. Strimzi 1.3.1 is tested by Strimzi on Kubernetes 1.32–1.37 |
| [kube-prometheus-stack](https://github.com/prometheus-community/helm-charts) in namespace `monitoring`, with `infra/helm/monitoring/kube-prometheus-stack-values.yaml` | chart 94.2.2 | Prometheus, Grafana, kube-state-metrics, node-exporter; the `PodMonitor` and `PrometheusRule` resources |
| A StorageClass (or `storage.local`) | | Kafka and the lakehouse volume (18 GiB each) |

Resources: about 30 vCPU in total for the NREC testbed (see the node table below). The
VNF limits are in `values.yaml`.

### Namespaces

The chart creates `vnf`, `ingest` and `lakehouse`. Create the others first:

```bash
kubectl create namespace iot
kubectl create namespace kafka        # if the Strimzi install did not
kubectl create namespace monitoring   # if kube-prometheus-stack did not
```

### Node labels

One node per VNF, plus an edge node and a data node, all with the label `iot-vnf-platform/role`:

```bash
kubectl label node <node> iot-vnf-platform/role=firewall-1   # and firewall-2, dpi, nat, encryption, compression
kubectl label node <node> iot-vnf-platform/role=edge         # IoT simulator and Kafka broker
kubectl label node <node> iot-vnf-platform/role=data         # IoT server
```

On a managed cloud, set the label on the node pool instead (one node pool per role), so that
new nodes get it too, e.g. `az aks nodepool add ... --labels iot-vnf-platform/role=dpi`.
Labels under `node-role.kubernetes.io/` cannot be set this way. NREC uses its existing labels and hostnames
(`values-nrec.yaml`).

Without labelled nodes (for example a small 2-node cluster), set `placement.enabled: false`: every pod is then placed by Kubernetes. The VNFs, chains and limits stay the same; only one-VNF-per-node is lost.

On a small cluster, also use `values-small.yaml`: it sets `placement.enabled: false` and lowers the CPU **requests** (the default ones add up to about 6 vCPU), so that every pod can be placed. Limits are not changed, so the VNFs are still throttled and OOM-killed. A small cluster also needs less traffic (`simulator.configMap`, e.g. `SIM_DEVICES=100` with `ci/kind/install.sh`).
Step-by-step for Azure: [docs/deploy/aks.md](../../../docs/deploy/aks.md).

The lakehouse jobs have no node rule: with `storage.local.enabled` they follow their local volume.
The VNFs tolerate the taint `dedicated=vnf:NoSchedule`; tainting the VNF nodes keeps other pods off them (optional, not set on NREC).

NREC testbed nodes:

| Node | vCPU | Role |
|---|---|---|
| master | 8 | control plane, Prometheus volume |
| edge-node | 4 | IoT simulator, Kafka |
| tool-node-1 | 4 | IoT server, lakehouse |
| worker-1 | 1 | firewall-1 |
| worker-2 | 2 | firewall-2 |
| worker-3 | 2 | dpi |
| worker-4 | 4 | encryption |
| worker-5 | 4 | compression |
| worker-6 | 1 | nat |

### Secrets (never in git)

```bash
# Upload trace of the IoT simulator (NNE 4G/5G measurements; proprietary, not in git or in
# any image). Without it the simulator does not start. Others can use a trace in the same
# format; ci/kind/install.sh makes a synthetic one when NNE_CSV is not set.
kubectl create secret generic nne-trace -n iot --from-file=node_950_C.csv=<path to the CSV>
# Encryption key, also needed by the IoT server (namespace ingest)
kubectl create secret generic enc-key -n ingest --from-literal=AES_KEY_HEX=<same key as encryption.aesKeyHex>
# Databricks push (optional: without it, only the databricks-push CronJob fails)
kubectl create secret generic databricks -n lakehouse --from-literal=host=<workspace URL> --from-literal=token=<token>
```

## Values

| Value | Meaning |
|---|---|
| `image.tag` | the commit tag of the images (`sha-<commit>`), built by `.github/workflows/images.yml` |
| `placement.enabled` | `true` = the node rules below (one VNF per node); `false` = none, for small clusters where Kubernetes places every pod |
| `placement.vnfKey` | node label key of the VNF nodes (value = VNF name) |
| `placement.edge` / `kafka` / `data` | node label (key, value) for the simulator, the Kafka broker, the server |
| `chains.sfc1.enabled` / `chains.sfc2.enabled` | switch a service chain off: its own VNFs and its devices in the simulator are left out (DPI stays) |
| `vnfs.<vnf>.requests` / `limits` | CPU and memory of each VNF |
| `requests.<part>` | CPU and memory requests of the simulator, server, lakehouse-ingest and the two CronJobs |
| `storage.className` | StorageClass for Kafka and the lakehouse; `""` = cluster default |
| `storage.local.enabled` | use the hand-made local volumes in `templates/storage/` (NREC only) |
| `simulator.configMap` | a ConfigMap (key `simulation.yaml`) replacing the simulator's config, e.g. fewer devices for a small cluster; `""` = the image's file |
| `encryption.aesKeyHex` | AES-256 key of the Encryption VNF; the default is a test key |
| `argocd.kubePrometheusStack` | also create the ArgoCD Application for kube-prometheus-stack |

`values-nrec.yaml` is the NREC testbed: hostnames instead of role labels, local volumes,
and the ArgoCD Application for kube-prometheus-stack.

## Files in `files/`

`data-quality-rules.yaml` and `dashboards.yaml` contain `{{ }}` of Prometheus and Grafana,
so they are included as plain files and not rendered by Helm. `dashboards.yaml` is generated
by `monitoring/grafana/build_dashboards.py`.
