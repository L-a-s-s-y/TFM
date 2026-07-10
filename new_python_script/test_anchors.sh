#!/bin/bash
# Heartbeats de los 4 anchors. Se mata con Ctrl+C.

#BROKER="${BROKER:-localhost}"
BROKER="192.168.178.47"
#ANCHORS=("00:01" "00:02" "00:03" "00:04" "00:05" "00:06" "00:07")
ANCHORS=("00:01" "00:02" "00:03" "00:04")
PIDS=()

cleanup() {
    echo
    echo "[ANCHORS] Deteniendo heartbeats..."
    for p in "${PIDS[@]}"; do
        kill "$p" 2>/dev/null
    done
    wait 2>/dev/null
    exit 0
}
trap cleanup INT TERM

for a in "${ANCHORS[@]}"; do
    (while true; do
        mosquitto_pub -h "$BROKER" -t "uwb/anchor_heartbeat/$a" -m '{"ts":0}'
        sleep 5
    done) &
    PIDS+=($!)
done

echo "[ANCHORS] Heartbeats activos para: ${ANCHORS[*]}"
echo "[ANCHORS] Pulsa Ctrl+C para parar."
wait