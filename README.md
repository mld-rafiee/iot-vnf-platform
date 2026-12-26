# IoT VNF Platform

A full-stack IoT data engineering testbed built on Kubernetes,
using Virtual Network Functions (VNFs) as the data processing layer.

Designed as a reproducible platform for researchers and developers
to study real-world IoT data flows, SFC-based processing, and
cloud-native data engineering.

## Architecture

```text
EDGE NODE                      CLOUD (NREC / Kubernetes)
─────────────────              ──────────────────────────────────────────────
IoT simulator                  SFC1: Firewall-1 → DPI → Encryption → Compression ─┐
(gateways, NNE 4G/5G   ─UDP─►                                                    ├─► IoT server
 traffic shaping)              SFC2: Firewall-2 → DPI → NAT ─────────────────────┘       │
                                                                                         ▼
                                                     Kafka (sfc1-egress, sfc2-egress, Strimzi)
                                                                                         │
                                                                                         ▼
                                                     Spark Structured Streaming → Delta Lake
                                                     (bronze sample, per-second gold tables)
```

## SFC Topology

| Chain | Path | Note |
|-------|------|------|
| SFC1 | `Firewall-1 → DPI → Encryption → Compression` | Security + bandwidth path |
| SFC2 | `Firewall-2 → DPI → NAT` | Inter-domain routing path |

DPI is shared between both chains. Every VNF runs a real engine: nftables and
conntrack (firewalls, NAT), Snort 3 (DPI), AES-256-GCM and Brotli.

## Node Map

| Node | Role |
|------|------|
| master | Kubernetes control plane, Prometheus, Grafana |
| worker-1 … worker-6 | One VNF each: Firewall-1, Firewall-2, DPI, Encryption, Compression, NAT |
| tool-node-1 | IoT server, Spark lakehouse application, ArgoCD, Kafka UI, Strimzi operator |
| edge-node | IoT simulator, Kafka broker |

## Build Phases

| Phase | Description | Status | Docs |
|-------|-------------|--------|------|
| 0 | Kubernetes bootstrap + ArgoCD | ✅ Complete | [phase-0](docs/phases/phase-0-k8s-bootstrap.md) |
| 1 | Kafka + IoT simulator ("data flows") | ✅ Complete | [phase-1](docs/phases/phase-1-kafka.md) |
| 2 | VNF service chains ("data is processed") | ✅ Complete | [phase-2](docs/phases/phase-2-vnfs.md) |
| 3 | Monitoring: Prometheus + Grafana, 1 s measurements ("data is watched") | ✅ Complete | [phase-3](docs/phases/phase-3-monitoring.md) |
| 4 | Lakehouse: Spark Structured Streaming + Delta Lake ("data is stored") | ✅ Complete | [phase-4](docs/phases/phase-4-lakehouse.md) |
| 5 | Databricks + dbt: upload every 6 h, tested training table ("data is clean") | ✅ Complete | [phase-5](docs/phases/phase-5-databricks.md) |
| 6 | Data quality: real-time rules in Prometheus ("data is trusted") | ✅ Complete | [phase-6](docs/phases/phase-6-data-quality.md) |
| 7 | CI/CD + Helm: images built in CI, one chart, kind test ("anyone can run it") | ✅ Complete | [phase-7](docs/phases/phase-7-cicd-helm.md) |

## Tech Stack

| Layer | Tool |
|-------|------|
| Orchestration | Kubernetes (kubeadm) |
| GitOps | ArgoCD |
| Message broker | Apache Kafka (Strimzi, KRaft) |
| Network functions | nftables, conntrack, Snort 3 |
| Stream processing | Apache Spark Structured Streaming |
| Table format | Delta Lake |
| Monitoring | Prometheus + Grafana, cAdvisor (1 s), node-exporter |
| Analytics | Databricks Free Edition, dbt (Phase 5) |
| CI/CD | GitHub Actions |
| Packaging | Helm chart (Phase 7) |

## Infrastructure

- **Cloud:** NREC (Norwegian Research and Education Cloud)
- **Orchestration:** Kubernetes (vanilla, kubeadm)
- **Nodes:** 9 total

## Quick Start

The whole platform is one Helm chart: [infra/helm/iot-vnf-platform](infra/helm/iot-vnf-platform/README.md)
(prerequisites, values, node labels).

On a Linux machine with Docker, kind, kubectl, helm and jq, a local test install
(9 kind nodes, 10 % of the NREC traffic, a synthetic upload trace):

```bash
git clone https://github.com/mld-rafiee/iot-vnf-platform.git
cd iot-vnf-platform
SIM_DEVICES=100 ci/kind/install.sh
ci/kind/check.sh
```

On an existing cluster: `SKIP_KIND=1 ci/kind/install.sh`. On Azure: [docs/deploy/aks.md](docs/deploy/aks.md).

## License

MIT
