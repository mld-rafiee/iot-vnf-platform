#!/usr/bin/env bash
# Checks that the platform works: every pod ready, messages reaching both Kafka
# topics of the enabled chains, and Prometheus receiving traffic measurements from
# every VNF (6, or fewer with a chain switched off in the chart values).
# Needs kubectl and jq; works on any cluster where install.sh ran.
set -euo pipefail
WAIT=${WAIT:-15m}
fail() { echo "FAIL: $*"; exit 1; }
step() { echo; echo "=== $* ($(date -u +%H:%M:%S) UTC)"; }

step "1. Kafka cluster ready"
kubectl -n kafka wait kafka/iot-kafka --for=condition=Ready --timeout="$WAIT"

step "1. all Deployments available"
for n in vnf iot ingest lakehouse kafka; do
  kubectl -n "$n" wait deploy --all --for=condition=Available --timeout="$WAIT"
done
kubectl -n monitoring rollout status ds/cadvisor --timeout="$WAIT"
kubectl get pods -A -o wide | grep -vE "Running|Completed" || true

offset() {   # sum of the end offsets of a topic's partitions
  kubectl -n kafka exec iot-kafka-dual-role-0 -c kafka -- \
    /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic "$1" \
    | awk -F: '{s += $3} END {print s + 0}'
}
# Enabled chains: SFC1 has the Deployment firewall-1, SFC2 has firewall-2.
TOPICS=""
kubectl -n vnf get deploy firewall-1 >/dev/null 2>&1 && TOPICS="$TOPICS sfc1-egress"
kubectl -n vnf get deploy firewall-2 >/dev/null 2>&1 && TOPICS="$TOPICS sfc2-egress"
NVNF=$(kubectl -n vnf get deploy -o name | wc -l | tr -d ' ')

step "2. messages reach Kafka (offsets must grow within 60 s)"
for t in $TOPICS; do
  a=$(offset "$t"); sleep 60; b=$(offset "$t")
  echo "$t: $a -> $b"
  [ "$b" -gt "$a" ] || fail "no new messages in $t"
done

PROM=/api/v1/namespaces/monitoring/services/http:kube-prometheus-stack-prometheus:9090/proxy/api/v1/query
q() { kubectl get --raw "$PROM?query=$(jq -rn --arg q "$1" '$q|@uri')" | jq -r '.data.result[0].value[1] // "0"'; }
step "3. Prometheus: traffic measured in all $NVNF VNFs"
QUERY='count(count by (pod) (rate(vnf_packets_ingress_total{namespace="vnf"}[1m]) > 0))'
for i in $(seq 1 20); do
  n=$(q "$QUERY"); echo "VNFs with traffic: $n"
  [ "$n" = "$NVNF" ] && break
  sleep 15
done
[ "$n" = "$NVNF" ] || fail "only $n of $NVNF VNFs report traffic"

echo; echo "PASS"
