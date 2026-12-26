# Phase 7: CI/CD + Helm

## Status: Complete ✅ (one run on AKS still to do)

## Overview

Phase 7 makes the platform installable by others. Before it, the platform was a set
of manifests written for the nine NREC nodes, with images built by hand on a laptop.
After it, every image is built by GitHub Actions, the whole platform is one Helm
chart, and a CI test installs that chart on a new cluster and checks that data flows.

```text
push to develop ──► images.yml ──► 8 images in ghcr.io, tag sha-<commit>
                                         │  image.tag in values.yaml
                                         ▼
PR ──► platform-kind-test.yml: kind cluster ─► install.sh ─► check.sh
                                         │  merge
                                         ▼
ArgoCD (NREC) ──► Helm chart infra/helm/iot-vnf-platform + values-nrec.yaml
```

By the end of this phase you have:

- Images built and pushed by CI, one tag per commit (`sha-<7 characters>`)
- One Helm chart for the whole platform, with value files for NREC and for small clusters
- A CI test that installs the platform on kind and checks it end to end
- ArgoCD deploying the chart on NREC (the old `k8s/` manifests are removed)
- A guide for Azure Kubernetes Service (`docs/deploy/aks.md`)

---

## Background

### Why one tag per commit

`latest` changes every time an image is pushed, so two installs a week apart can run
different code without any file changing. With `sha-<commit>`, the chart names exactly
one version of every image, and a result can be traced to the commit that produced it.
`imagePullPolicy: IfNotPresent` is enough, because a tag never changes.

### Why Helm and not Terraform

Terraform and Ansible would create the NREC machines and install Kubernetes. That only
helps someone with an NREC account, and the NREC cluster already exists. What others
need is to install the platform on *their* cluster (a cloud service, their own servers,
or kind), so the work went into the chart instead.

### Why a kind test

kind runs a whole Kubernetes cluster as Docker containers on one machine, so a GitHub
runner (4 vCPU) can install the full platform on every pull request. It proves that the
chart, the prerequisites and the install steps work on a cluster that is not NREC. It
does not reproduce NREC's performance: all kind nodes share the runner's CPU, so the
test runs at 10 % of the NREC traffic (100 devices per gateway instead of 1000).

---

## What was built

### 1. Images in CI (`.github/workflows/images.yml`)

Builds the 8 images (firewall, dpi, nat, encryption, compression, iot-server,
iot-simulator, spark-lakehouse) on every push to `develop` or `main`, and pushes them to
`ghcr.io/mld-rafiee/iot-vnf-platform/<name>` as `sha-<commit>` and `latest`.

The NNE trace `node_950_C.csv` is not public. It is kept out of the images
(`.dockerignore`) and mounted from the Secret `nne-trace` in namespace `iot`.

### 2. Helm chart (`infra/helm/iot-vnf-platform/`)

The chart holds everything that was in `k8s/`: namespaces, the six VNFs, the IoT
simulator and server, the Kafka cluster and topics (Strimzi resources), Kafka UI, the
lakehouse application and its CronJobs, cAdvisor, PodMonitors, Grafana dashboards and
the data-quality rules. Rendered with `values-nrec.yaml`, it gives the same 42
resources as the old manifests.

| File | Use |
|---|---|
| `values.yaml` | defaults for any cluster: image tag, VNF limits, node labels `iot-vnf-platform/role` |
| `values-nrec.yaml` | NREC: node hostnames, local volumes, the ArgoCD Application for kube-prometheus-stack |
| `values-small.yaml` | small clusters: no node rules, lower CPU requests, same limits |

The VNF **limits** are the same everywhere, so throttling and OOM happen as on NREC
(see Phase 2, "Resource configuration (Static)"). Only **requests** change in
`values-small.yaml`: they decide where Kubernetes can place a pod, and the default ones
add up to about 6 vCPU.

Prerequisites, values and node labels are described in the chart's `README.md`.

### 3. ArgoCD deploys the chart

The Application `iot-vnf-platform` (`k8s/argocd/iot-vnf-platform-app.yaml`) points at
the chart with `values.yaml` and `values-nrec.yaml`, branch `develop`. The switch from
`k8s/` showed `Synced` with no difference, and `k8s/` was then removed.

### 4. kind test (`.github/workflows/platform-kind-test.yml`, `ci/kind/`)

Runs on pull requests and pushes that change the chart or `ci/kind/`:

1. kind cluster: 1 control plane + 8 labelled workers, Kubernetes 1.37.0 (NREC: 1.37.4; kind's newest 1.37 image)
2. `ci/kind/install.sh`: Strimzi 1.3.1, kube-prometheus-stack 94.2.2, secrets, the chart.
   Without the NNE file it creates a synthetic upload trace.
3. `ci/kind/check.sh`: every pod ready, both Kafka egress topics growing, Prometheus
   receiving traffic measurements from all 6 VNFs

On failure it prints node load, pod states, events and the logs of every pod not ready.
`install.sh` and `check.sh` also work on an existing cluster (`SKIP_KIND=1`).

### 5. AKS guide (`docs/deploy/aks.md`)

Two non-burstable nodes (Standard_E2as_v4) in an Azure for Students subscription, with
`values-small.yaml` and 100 devices per gateway.

---

## Changes found on the way

| Change | Why |
|---|---|
| Node label `iot-vnf-platform/role` instead of `node-role.kubernetes.io/*` | AKS, GKE and EKS do not allow that prefix on node pools |
| Kafka UI: `kafbat/kafka-ui:v1.5.0` | `provectuslabs/kafka-ui` is no longer maintained; kafbat is its continuation |
| Strimzi User Operator removed | no `KafkaUser` resources; it crash-looped on kind |
| `enc-key-secret.yaml` renamed to `enc-key.yaml` | the `.gitignore` rule `*-secret.yaml` had kept the template out of git |
| GitHub Actions on Node 24 versions | Node 20 actions are deprecated |

---

## Updating the platform

```text
1. change code, PR to develop, merge      → images.yml builds sha-<commit>
2. set image.tag in values.yaml, PR       → platform-kind-test.yml installs and checks it
3. merge to develop                       → ArgoCD updates NREC
```

---

## Files

| Path | What |
|---|---|
| `.github/workflows/images.yml` | builds and pushes the 8 images |
| `.github/workflows/platform-kind-test.yml` | kind test |
| `infra/helm/iot-vnf-platform/` | the chart (`README.md`, value files, `templates/`, `files/`) |
| `ci/kind/` | `kind-config.yaml`, `install.sh`, `check.sh`, kube-prometheus-stack values for kind |
| `k8s/argocd/iot-vnf-platform-app.yaml` | ArgoCD Application (the chart, branch `develop`) |
| `docs/deploy/aks.md` | Azure guide |

## Future work

- One run on AKS following `docs/deploy/aks.md`
- Kubernetes ≥ 1.35 on NREC (in-place resize, for the Dynamic resource configuration)
- Phase 8: configurable topology (chains on or off, VNF order, extra instances)
