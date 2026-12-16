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
| 5 | dbt + orchestration, Databricks ("data is clean") | ⏳ Next | |
| 6 | Data quality ("data is trusted") | ⏳ Pending | |
| 7 | CI/CD + IaC, Helm profiles ("anyone can run it") | ⏳ Pending | |

## Releases

| Tag | Content |
|-----|---------|
| v0.2.0 | Phases 0 and 1 |
| v0.3.0 | Phase 2 |
| v0.4.0 | Lakehouse (Phase 4; built before monitoring, see below) |
| v0.5.0 | Monitoring (Phase 3) and the Prometheus export |
| v0.5.1 | Phase order corrected: monitoring is Phase 3, the lakehouse Phase 4 |

The lakehouse was built first. Monitoring was then made Phase 3 because it is
the base the data platform relies on (Google SRE service reliability
hierarchy; performance measurement as part of every network function in ETSI
NFV and 3GPP management), and because the lakehouse exports its measurements.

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
| IaC | Terraform + Ansible + Helm (Phase 7) |

## Infrastructure

- **Cloud:** NREC (Norwegian Research and Education Cloud)
- **Orchestration:** Kubernetes (vanilla, kubeadm)
- **Nodes:** 9 total

## Quick Start

> Coming after Phase 7: full one-command deployment

## License

MIT
