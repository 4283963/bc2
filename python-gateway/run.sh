#!/bin/bash
set -e

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
cd "$SCRIPT_DIR"

MAX_RESTARTS=10
RESTART_WINDOW=300
restart_count=0
restart_timestamps=()

log() {
    echo "[$(date '+%Y-%m-%d %H:%M:%S')] $1"
}

cleanup_old_restarts() {
    local now=$(date +%s)
    local valid_timestamps=()
    for ts in "${restart_timestamps[@]}"; do
        if [ $((now - ts)) -lt $RESTART_WINDOW ]; then
            valid_timestamps+=($ts)
        fi
    done
    restart_timestamps=("${valid_timestamps[@]}")
    restart_count=${#restart_timestamps[@]}
}

check_rate_limit() {
    cleanup_old_restarts
    if [ $restart_count -ge $MAX_RESTARTS ]; then
        log "Too many restarts ($restart_count in $RESTART_WINDOW seconds), waiting 60s..."
        sleep 60
        restart_timestamps=()
        restart_count=0
    fi
}

handle_shutdown() {
    log "Shutdown signal received"
    exit 0
}

trap handle_shutdown SIGTERM SIGINT

log "Starting Python Gateway (daemon mode)"

while true; do
    check_rate_limit

    log "Starting gateway process..."
    python -u gateway.py 2>&1 | tee -a gateway.log
    EXIT_CODE=${PIPESTATUS[0]}

    restart_timestamps+=($(date +%s))
    restart_count=$((restart_count + 1))

    log "Gateway exited with code $EXIT_CODE (restart $restart_count/$MAX_RESTARTS)"

    if [ $EXIT_CODE -eq 0 ]; then
        log "Normal exit"
        exit 0
    fi

    sleep 3
done
