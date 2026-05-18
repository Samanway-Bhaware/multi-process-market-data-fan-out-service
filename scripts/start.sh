#!/usr/bin/env bash
# ─── Start the full cluster ───────────────────────────────────────────────────
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"
BUILD_DIR="${ROOT_DIR}/build"
BIN_DIR="${BUILD_DIR}/bin"
CONFIG="${ROOT_DIR}/config/config.yaml"
LOG_DIR="${ROOT_DIR}/logs"

usage() {
    echo "Usage: $0 [--config <path>] [--build-dir <path>] [--release|--debug]"
    exit 1
}

BUILD_TYPE="Release"
while [[ $# -gt 0 ]]; do
    case "$1" in
        --config)    CONFIG="$2";     shift 2 ;;
        --build-dir) BUILD_DIR="$2";  shift 2 ;;
        --release)   BUILD_TYPE="Release"; shift ;;
        --debug)     BUILD_TYPE="Debug"; shift ;;
        *)           usage ;;
    esac
done

# ── 1. Build ──────────────────────────────────────────────────────────────────
echo "[start] Building (${BUILD_TYPE})..."
cmake -S "${ROOT_DIR}" -B "${BUILD_DIR}" \
    -DCMAKE_BUILD_TYPE="${BUILD_TYPE}" \
    -DCMAKE_RUNTIME_OUTPUT_DIRECTORY="${BIN_DIR}" \
    -DCMAKE_LIBRARY_OUTPUT_DIRECTORY="${BUILD_DIR}/lib" \
    -DCMAKE_ARCHIVE_OUTPUT_DIRECTORY="${BUILD_DIR}/lib" \
    -GNinja \
    -Wno-dev

cmake --build "${BUILD_DIR}" --parallel "$(nproc 2>/dev/null || sysctl -n hw.ncpu)"
echo "[start] Build complete: ${BIN_DIR}"

# ── 2. Setup hugepages (Linux only) ──────────────────────────────────────────
if [[ "$(uname)" == "Linux" ]]; then
    HUGEPAGES=$(awk '/HugePages_Free/{print $2}' /proc/meminfo)
    if [[ "${HUGEPAGES}" -lt 64 ]]; then
        echo "[start] Warning: fewer than 64 free hugepages (${HUGEPAGES})"
    fi
fi

# ── 3. Clean up stale SHM segments ───────────────────────────────────────────
echo "[start] Cleaning stale SHM segments..."
if [[ "$(uname)" == "Linux" ]]; then
    for f in /dev/shm/mktdata_*; do
        [[ -e "$f" ]] && rm -f "$f" && echo "  removed $f"
    done
elif [[ "$(uname)" == "Darwin" ]]; then
    # macOS stores POSIX shm in /tmp/... no easy glob; use ipcrm
    true
fi

# ── 4. Create log directory ───────────────────────────────────────────────────
mkdir -p "${LOG_DIR}"

# ── 5. Start control plane (which in turn starts ingress + shards) ────────────
echo "[start] Starting control plane..."
python3 -m control_plane.controller "${CONFIG}" \
    --binary-dir "${BIN_DIR}" \
    > "${LOG_DIR}/controller.log" 2>&1 &

CTRL_PID=$!
echo "[start] Controller PID=${CTRL_PID}"
echo "${CTRL_PID}" > "${LOG_DIR}/controller.pid"

# ── 6. Wait for HTTP API to become available ─────────────────────────────────
echo "[start] Waiting for HTTP API on :8080..."
for i in $(seq 1 30); do
    if curl -sf http://localhost:8080/status > /dev/null 2>&1; then
        echo "[start] Cluster is up."
        curl -s http://localhost:8080/status | python3 -m json.tool
        break
    fi
    sleep 1
done

echo ""
echo "Logs:    ${LOG_DIR}/"
echo "Status:  curl http://localhost:8080/status"
echo "Stop:    ${SCRIPT_DIR}/stop.sh"
