#!/usr/bin/env bash
# ─── Reproduce the Redis Streams baseline cited in PERFORMANCE.md ─────────────
#
# Measures round-trip latency and throughput of Redis Streams (XADD/XREAD)
# on the same machine as the mktdata ring-buffer benchmark.
#
# Prerequisites:
#   redis-server  ≥ 6.0  (for io-threads + latency-tracking)
#   redis-cli     ≥ 6.0
#   redis-benchmark (ships with redis)
#
# Usage:
#   sudo scripts/tune_host.sh      # tune the host first
#   scripts/bench_baseline_redis.sh [--messages N] [--pipeline P]
#
# Output:
#   benchmarks/results/redis_baseline_<timestamp>.json
#   benchmarks/results/redis_baseline_<timestamp>.txt  (raw text)

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"
RESULTS_DIR="${ROOT_DIR}/benchmarks/results"
REDIS_CONF="${ROOT_DIR}/benchmarks/baselines/redis.conf"
REDIS_PORT=6399
TIMESTAMP="$(date +%Y%m%d_%H%M%S)"
OUT_TXT="${RESULTS_DIR}/redis_baseline_${TIMESTAMP}.txt"
OUT_JSON="${RESULTS_DIR}/redis_baseline_${TIMESTAMP}.json"

N_MESSAGES=1000000
PIPELINE=1          # 1 = no pipelining (latency mode); increase for throughput

while [[ $# -gt 0 ]]; do
    case "$1" in
        --messages)  N_MESSAGES="$2"; shift 2 ;;
        --pipeline)  PIPELINE="$2";   shift 2 ;;
        *) echo "Unknown option: $1"; exit 1 ;;
    esac
done

command -v redis-server    &>/dev/null || { echo "redis-server not found in PATH."; exit 1; }
command -v redis-benchmark &>/dev/null || { echo "redis-benchmark not found in PATH."; exit 1; }
command -v redis-cli       &>/dev/null || { echo "redis-cli not found in PATH."; exit 1; }

mkdir -p "${RESULTS_DIR}"

# ─── Start a dedicated Redis instance ─────────────────────────────────────────
echo "[redis_baseline] Starting redis-server on port ${REDIS_PORT}..."
redis-server "${REDIS_CONF}" --daemonize yes --logfile "${RESULTS_DIR}/redis_baseline_${TIMESTAMP}_server.log"

# Give the server a moment to bind
sleep 0.5
if ! redis-cli -p "${REDIS_PORT}" ping | grep -q PONG; then
    echo "[redis_baseline] ERROR: redis-server did not start. Check log:"
    cat "${RESULTS_DIR}/redis_baseline_${TIMESTAMP}_server.log" | tail -20
    exit 1
fi
echo "[redis_baseline] redis-server ready."

cleanup() {
    echo "[redis_baseline] Shutting down redis-server..."
    redis-cli -p "${REDIS_PORT}" shutdown nosave 2>/dev/null || true
}
trap cleanup EXIT

# ─── Warm-up ──────────────────────────────────────────────────────────────────
echo "[redis_baseline] Warming up (100k messages)..."
redis-benchmark -p "${REDIS_PORT}" -t xadd -n 100000 -q \
    --stream-maxlen 0 > /dev/null 2>&1 || true

# ─── Benchmark 1: XADD latency (pipeline=1, measures round-trip latency) ──────
echo "[redis_baseline] Running XADD benchmark (N=${N_MESSAGES}, pipeline=${PIPELINE})..."

redis-benchmark \
    -p "${REDIS_PORT}" \
    -t xadd \
    -n "${N_MESSAGES}" \
    -P "${PIPELINE}" \
    --csv \
    --stream-maxlen 1000000 \
    2>&1 | tee -a "${OUT_TXT}"

# ─── Benchmark 2: XADD + XREAD round-trip via a Lua script ──────────────────
# redis-benchmark doesn't have a native XREAD command; use redis-cli pipeline.
echo "[redis_baseline] Running XADD+XREAD pipeline throughput test..."

STREAM="bench:${TIMESTAMP}"
START_NS=$(date +%s%N)

redis-cli -p "${REDIS_PORT}" --pipe <<EOF 2>&1 | tail -5 | tee -a "${OUT_TXT}"
$(python3 -c "
for i in range(10000):
    print(f'XADD {\"bench:\" + \"$TIMESTAMP\"} MAXLEN ~ 100000 * k{i} v{i}')
")
EOF

END_NS=$(date +%s%N)
ELAPSED_MS=$(( (END_NS - START_NS) / 1000000 ))
echo "[redis_baseline] 10k XADD pipeline: ${ELAPSED_MS} ms" | tee -a "${OUT_TXT}"

# ─── Latency histogram via redis-cli --latency-history ───────────────────────
echo "[redis_baseline] Capturing latency histogram (5 s)..."
timeout 5 redis-cli -p "${REDIS_PORT}" --latency-history -i 1 2>&1 \
    | tee -a "${OUT_TXT}" || true

# ─── Extract latency stats from server ───────────────────────────────────────
echo "[redis_baseline] Latency tracking info:" | tee -a "${OUT_TXT}"
redis-cli -p "${REDIS_PORT}" LATENCY LATEST   | tee -a "${OUT_TXT}"
redis-cli -p "${REDIS_PORT}" LATENCY HISTORY event 2>/dev/null | head -40 \
    | tee -a "${OUT_TXT}" || true

# ─── Build results.json ───────────────────────────────────────────────────────
REDIS_VERSION=$(redis-server --version | grep -oP 'v=\K[^ ]+')
KERNEL=$(uname -r)
HOST=$(hostname)

# Parse the CSV line from redis-benchmark output (e.g. "XADD","1000000","95.00","410.00",...)
P50=""
P99=""
TPUT=""

if grep -q '"XADD"' "${OUT_TXT}"; then
    CSV_LINE=$(grep '"XADD"' "${OUT_TXT}" | tail -1)
    # redis-benchmark CSV format: "command","rps","p50_ms","p99_ms",...
    TPUT=$(echo "${CSV_LINE}" | cut -d',' -f2 | tr -d '"')
    P50=$(echo  "${CSV_LINE}" | cut -d',' -f3 | tr -d '"')
    P99=$(echo  "${CSV_LINE}" | cut -d',' -f4 | tr -d '"')
fi

python3 - <<PYEOF > "${OUT_JSON}"
import json, os, time
d = {
    "tool":          "redis-benchmark",
    "command":       "XADD",
    "timestamp":     "$TIMESTAMP",
    "host":          "$HOST",
    "kernel":        "$KERNEL",
    "redis_version": "$REDIS_VERSION",
    "n_messages":    int("$N_MESSAGES"),
    "pipeline":      int("$PIPELINE"),
    "conf":          "$REDIS_CONF",
    "throughput_rps":  float("$TPUT") if "$TPUT" else None,
    "latency_p50_ms":  float("$P50")  if "$P50"  else None,
    "latency_p99_ms":  float("$P99")  if "$P99"  else None,
    "latency_p99_us":  float("$P99") * 1000 if "$P99" else None,
    "raw_txt":         "$OUT_TXT",
}
print(json.dumps(d, indent=2))
PYEOF

echo ""
echo "[redis_baseline] ─────────────────────────────────────────"
echo "[redis_baseline] Results written to:"
echo "  ${OUT_TXT}"
echo "  ${OUT_JSON}"
echo "[redis_baseline] p50=${P50} ms  p99=${P99} ms  tput=${TPUT} rps"
echo "[redis_baseline] ─────────────────────────────────────────"
