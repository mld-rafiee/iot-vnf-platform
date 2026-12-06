#!/bin/bash
# DPI VNF entrypoint: Snort 3 (IDS on the pod interface) and the DPI forwarder
# run side by side, as in the original testbed. If either one stops, the container
# stops, so Kubernetes restarts the pod. There is no fallback: a DPI pod without a
# running Snort is not a DPI pod.
set -uo pipefail
# stdbuf: Snort writes with plain stdio, which buffers fully when stdout is a file;
# line buffering makes its messages (and the container log) appear as they happen.

IFACE="${SNORT_IFACE:-eth0}"
LOG_DIR="${SNORT_LOG_DIR:-/var/log/snort}"
SNORT_CMD="${SNORT_CMD:-stdbuf -oL -eL snort --daq-dir /usr/local/lib/daq --daq afpacket --daq-mode passive -i ${IFACE} -c /etc/snort/snort_iot.lua -l ${LOG_DIR} -k none}"
APP_CMD="${APP_CMD:-python3 /app/main.py}"

mkdir -p "$LOG_DIR"
: > "$LOG_DIR/snort.out"

echo "[entrypoint] starting Snort: ${SNORT_CMD}"
$SNORT_CMD > "$LOG_DIR/snort.out" 2>&1 &
SNORT_PID=$!
tail -n +1 -F "$LOG_DIR/snort.out" &
TAIL_PID=$!

echo "[entrypoint] starting the DPI forwarder: ${APP_CMD}"
$APP_CMD &
APP_PID=$!

STOPPING=0
stop_all() { kill -TERM "$APP_PID" "$SNORT_PID" "$TAIL_PID" 2>/dev/null; }
trap 'STOPPING=1; stop_all' TERM INT

wait -n "$SNORT_PID" "$APP_PID"
CODE=$?

if [ "$STOPPING" = 0 ]; then
    if ! kill -0 "$SNORT_PID" 2>/dev/null; then echo "[entrypoint] Snort exited (code $CODE): stopping the container"
    else echo "[entrypoint] the DPI forwarder exited (code $CODE): stopping the container"; fi
    stop_all; wait
    exit $(( CODE == 0 ? 1 : CODE ))
fi
wait
exit 0
