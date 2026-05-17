#!/usr/bin/env bash
# ─── Graceful cluster shutdown ────────────────────────────────────────────────
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"
LOG_DIR="${ROOT_DIR}/logs"
PID_FILE="${LOG_DIR}/controller.pid"

# ── 1. Send graceful stop via HTTP API ────────────────────────────────────────
if curl -sf http://localhost:8080/status > /dev/null 2>&1; then
    echo "[stop] Sending graceful stop to controller..."
    curl -sf -X POST http://localhost:8080/status > /dev/null 2>&1 || true
fi

# ── 2. SIGTERM the controller process ────────────────────────────────────────
if [[ -f "${PID_FILE}" ]]; then
    PID="$(cat "${PID_FILE}")"
    if kill -0 "${PID}" 2>/dev/null; then
        echo "[stop] Sending SIGTERM to controller (pid=${PID})..."
        kill -TERM "${PID}"
        for i in $(seq 1 10); do
            kill -0 "${PID}" 2>/dev/null || { echo "[stop] Controller stopped."; break; }
            sleep 1
        done
        kill -0 "${PID}" 2>/dev/null && { echo "[stop] Force-killing controller..."; kill -KILL "${PID}"; }
    fi
    rm -f "${PID_FILE}"
fi

# ── 3. Kill any leftover ingress / shard processes ────────────────────────────
for PROC in ingress shard_worker consumer; do
    PIDS="$(pgrep -x "${PROC}" 2>/dev/null || true)"
    if [[ -n "${PIDS}" ]]; then
        echo "[stop] Killing ${PROC} pids: ${PIDS}"
        kill -TERM ${PIDS} 2>/dev/null || true
    fi
done

# ── 4. Remove SHM segments ───────────────────────────────────────────────────
echo "[stop] Removing SHM segments..."
if [[ "$(uname)" == "Linux" ]]; then
    for f in /dev/shm/mktdata_*; do
        [[ -e "$f" ]] && rm -f "$f" && echo "  removed $f"
    done
fi

echo "[stop] Done."
