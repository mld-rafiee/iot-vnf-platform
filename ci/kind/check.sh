#!/usr/bin/env bash
# Checks that the platform works: every pod ready, messages reaching both Kafka
# topics, and Prometheus receiving traffic measurements from all 6 VNFs.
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
step "2. messages reach Kafka (offsets must grow within 60 s)"
for t in sfc1-egress sfc2-egress; do
  a=$(offset "$t"); sleep 60; b=$(offset "$t")
  echo "$t: $a -> $b"
  [ "$b" -gt "$a" ] || fail "no new messages in $t"
done

PROM=/api/v1/namespaces/monitoring/services/http:kube-prometheus-stack-prometheus:9090/proxy/api/v1/query
q() { kubectl get --raw "$PROM?query=$(jq -rn --arg q "$1" '$q|@uri')" | jq -r '.data.result[0].value[1] // "0"'; }
step "3. Prometheus: traffic measured in all 6 VNFs"
QUERY='count(count by (pod) (rate(vnf_packets_ingress_total{namespace="vnf"}[1m]) > 0))'
for i in $(seq 1 20); do
  n=$(q "$QUERY"); echo "VNFs with traffic: $n"
  [ "$n" = "6" ] && break
  sleep 15
done
[ "$n" = "6" ] || fail "only $n of 6 VNFs report traffic"

echo; echo "PASS"
