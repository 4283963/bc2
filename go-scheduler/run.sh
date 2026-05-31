#!/bin/bash
set -e

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
cd "$SCRIPT_DIR"

MAX_RESTARTS=5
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
        log "Too many restarts ($restart_count), waiting 60s..."
        sleep 60
        restart_timestamps=()
        restart_count=0
    fi
}

trap "exit" SIGTERM SIGINT

log "Building Go scheduler..."
go build -o scheduler cmd/main.go

log "Starting Go Scheduler (daemon mode)"

while true; do
    check_rate_limit

    log "Starting scheduler process..."
    ./scheduler 2>&1 | tee -a scheduler.log
    EXIT_CODE=${PIPESTATUS[0]}

    restart_timestamps+=($(date +%s))
    restart_count=$((restart_count + 1))

    log "Scheduler exited with code $EXIT_CODE (restart $restart_count/$MAX_RESTARTS)"

    if [ $EXIT_CODE -eq 0 ]; then
        exit 0
    fi

    sleep 3
done
