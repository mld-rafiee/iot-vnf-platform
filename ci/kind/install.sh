#!/usr/bin/env bash
# Installs the platform on a new kind cluster: the cluster, the prerequisites
# (Strimzi, kube-prometheus-stack), the secrets, and the Helm chart.
# Used by .github/workflows/platform-kind-test.yml, and by hand on any Linux
# machine with Docker, kind, kubectl, helm and curl (run from the repo root).
#
#   ci/kind/install.sh                     # new kind cluster "iot"
#   SKIP_KIND=1 ci/kind/install.sh         # an existing cluster (current kubectl context)
#   EXTRA_VALUES="-f my.yaml" ci/kind/install.sh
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

step "iot-vnf-platform chart"
# shellcheck disable=SC2086
helm upgrade --install iot-vnf-platform "$CHART" ${EXTRA_VALUES:-}

step "secret enc-key in namespace ingest (the IoT server waits for it)"
kubectl -n ingest create secret generic enc-key --from-literal=AES_KEY_HEX="$AES_KEY_HEX" \
  --dry-run=client -o yaml | kubectl apply -f -

echo; echo "Installed. Check with: ci/kind/check.sh"
