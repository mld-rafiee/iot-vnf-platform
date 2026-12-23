#!/usr/bin/env bash
# Installs the platform on a new kind cluster: the cluster, the prerequisites
# (Strimzi, kube-prometheus-stack), the secrets, and the Helm chart.
# Used by .github/workflows/platform-kind-test.yml, and by hand on any Linux
# machine with Docker, kind, kubectl, helm and curl (run from the repo root).
#
#   ci/kind/install.sh                     # new kind cluster "iot"
#   SKIP_KIND=1 ci/kind/install.sh         # an existing cluster (current kubectl context)
#   EXTRA_VALUES="-f my.yaml" ci/kind/install.sh
#   NNE_CSV=path/to/node_950_C.csv ci/kind/install.sh   # the real NNE trace
# Without NNE_CSV, the simulator gets a SYNTHETIC upload trace (see below):
# the platform works, but its traffic shape is not the one of the NNE dataset.
#   SIM_DEVICES=100 ci/kind/install.sh    # devices per gateway (NREC: 1000)
# All kind nodes share one machine: with NREC's 1000 devices (~22,000 readings/s)
# a 4-vCPU CI runner is overloaded (Kafka's health checks time out), so CI uses fewer.
set -euo pipefail

CLUSTER=${CLUSTER:-iot}
STRIMZI_VERSION=${STRIMZI_VERSION:-1.3.1}          # as on NREC
KPS_VERSION=${KPS_VERSION:-94.2.2}                 # kube-prometheus-stack chart, as on NREC
CHART=infra/helm/iot-vnf-platform
# Test key of the Encryption VNF: the chart's default (encryption.aesKeyHex)
AES_KEY_HEX=${AES_KEY_HEX:-a1b2c3d4e5f6a7b8c9d0e1f2a3b4c5d6e7f8a9b0c1d2e3f4a5b6c7d8e9f0a1b2}

step() { echo; echo "=== $* ($(date -u +%H:%M:%S) UTC)"; }
ns()   { kubectl create namespace "$1" --dry-run=client -o yaml | kubectl apply -f - >/dev/null; }

if [ -z "${SKIP_KIND:-}" ]; then
  step "kind cluster $CLUSTER"
  kind create cluster --name "$CLUSTER" --config ci/kind/kind-config.yaml --wait 5m
fi
kubectl get nodes -L iot-vnf-platform/role

step "namespaces created outside the chart"
for n in iot kafka monitoring; do ns "$n"; done

step "Strimzi $STRIMZI_VERSION (watches namespace kafka)"
curl -fsSL "https://github.com/strimzi/strimzi-kafka-operator/releases/download/${STRIMZI_VERSION}/strimzi-cluster-operator-${STRIMZI_VERSION}.yaml" \
  | sed 's/namespace: myproject/namespace: kafka/' \
  | kubectl apply --server-side -n kafka -f -
kubectl -n kafka rollout status deploy/strimzi-cluster-operator --timeout=5m

step "kube-prometheus-stack $KPS_VERSION"
kubectl -n monitoring create secret generic grafana-admin \
  --from-literal=admin-user=admin --from-literal=admin-password="$(openssl rand -hex 12)" \
  --dry-run=client -o yaml | kubectl apply -f -
helm repo add prometheus-community https://prometheus-community.github.io/helm-charts >/dev/null
helm repo update prometheus-community >/dev/null
helm upgrade --install kube-prometheus-stack prometheus-community/kube-prometheus-stack \
  --version "$KPS_VERSION" -n monitoring \
  -f infra/helm/monitoring/kube-prometheus-stack-values.yaml \
  -f ci/kind/kube-prometheus-stack-kind.yaml \
  --wait --timeout 10m

step "simulator config: ${SIM_DEVICES:-1000} devices per gateway"
SIM_CONFIG=$(mktemp --suffix=.yaml)
python3 -c "import yaml" 2>/dev/null || pip3 install --user --break-system-packages pyyaml
python3 - "${SIM_DEVICES:-1000}" "$SIM_CONFIG" <<'PY'
import sys, yaml
cfg = yaml.safe_load(open("edge/iot-simulator/config/simulation.yaml"))
cfg["scaling"]["fixed"]["devices_per_gateway"] = int(sys.argv[1])
yaml.safe_dump(cfg, open(sys.argv[2], "w"), sort_keys=False)
PY
ns iot
kubectl -n iot create configmap sim-config --from-file=simulation.yaml="$SIM_CONFIG" \
  --dry-run=client -o yaml | kubectl apply -f -

step "iot-vnf-platform chart"
# shellcheck disable=SC2086
helm upgrade --install iot-vnf-platform "$CHART" --set simulator.configMap=sim-config ${EXTRA_VALUES:-}

step "secret enc-key in namespace ingest (the IoT server waits for it)"
kubectl -n ingest create secret generic enc-key --from-literal=AES_KEY_HEX="$AES_KEY_HEX" \
  --dry-run=client -o yaml | kubectl apply -f -

step "wait for Kafka before traffic starts"
# The simulator starts only once its Secret nne-trace exists. Creating it after
# Kafka is ready keeps the traffic from slowing down Kafka's start: on a 4-vCPU
# runner, startup and traffic together used the whole CPU and Strimzi's topic
# operator failed its startup probe (2026-12-23).
kubectl -n kafka wait kafka/iot-kafka --for=condition=Ready --timeout=20m

step "secret nne-trace in namespace iot (upload trace of the IoT simulator)"
if [ -n "${NNE_CSV:-}" ]; then
  TRACE=$NNE_CSV; echo "real NNE trace: $TRACE"
else
  # Synthetic trace in the NNE file format: one upload rate per row (Mbps),
  # a daily curve around 30 Mbps plus noise, fixed seed, 2 days of 60 s rows.
  TRACE=$(mktemp --suffix=.csv)
  python3 - "$TRACE" <<'PY'
import math, random, sys
random.seed(950)
with open(sys.argv[1], "w") as f:
    f.write("synthetic\n")
    f.write("ts;speedtest_ul_mbps\n")
    for i in range(2 * 24 * 60):
        day = 30 + 15 * math.sin(2 * math.pi * (i % 1440) / 1440 - math.pi / 2)
        f.write(f"{i};{max(5.0, min(80.0, random.gauss(day, 6))):.2f}\n")
PY
  echo "SYNTHETIC trace (set NNE_CSV for the real one): $TRACE"
fi
kubectl -n iot create secret generic nne-trace --from-file=node_950_C.csv="$TRACE" \
  --dry-run=client -o yaml | kubectl apply -f -

echo; echo "Installed. Check with: ci/kind/check.sh"
