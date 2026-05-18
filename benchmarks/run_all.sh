#!/usr/bin/env bash
# ─── Full benchmark suite: produces results.json + host_meta.json ─────────────
#
# Usage:
#   benchmarks/run_all.sh [--build-dir <path>] [--iterations N] [--messages M]
#
# Outputs (written to benchmarks/results/<timestamp>/):
#   results.json     – throughput, p50/p95/p99/p999/max latencies, drops,
#                      ring-fullness samples, across all iterations + aggregate.
#   host_meta.json   – hardware, kernel, tuning state captured at run time.
#   raw_*.txt        – per-iteration stdout from bench_throughput.
#
# The script runs N_ITER iterations (default 5), discards the first (cold cache),
# and reports median + max p99 across the remaining iterations.
#
# Requirements:
#   - cmake --build build --target bench_throughput  must have already succeeded.
#   - python3 in PATH (for JSON assembly).

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"

BUILD_DIR="${ROOT_DIR}/build"
N_ITER=5
N_MESSAGES=10000000
RING_CAPACITY=65536
TIMESTAMP="$(date +%Y%m%d_%H%M%S)"
OUT_DIR="${SCRIPT_DIR}/results/${TIMESTAMP}"

while [[ $# -gt 0 ]]; do
    case "$1" in
        --build-dir)  BUILD_DIR="$2";   shift 2 ;;
        --iterations) N_ITER="$2";      shift 2 ;;
        --messages)   N_MESSAGES="$2";  shift 2 ;;
        --ring-cap)   RING_CAPACITY="$2"; shift 2 ;;
        *) echo "Unknown option: $1"; exit 1 ;;
    esac
done

BENCH="${BUILD_DIR}/bench_throughput"
[[ -x "${BENCH}" ]] || {
    echo "[run_all] bench_throughput not found at ${BENCH}."
    echo "Run: cmake --build ${BUILD_DIR} --target bench_throughput"
    exit 1
}

mkdir -p "${OUT_DIR}"

log() { echo "[run_all] $*"; }

# ─── 1. Capture host metadata ─────────────────────────────────────────────────
log "Capturing host metadata..."

python3 - "${OUT_DIR}/host_meta.json" <<'PYEOF'
import json, os, subprocess, sys, re

def read_file(path, default=""):
    try:
        with open(path) as f: return f.read().strip()
    except Exception: return default

def run(cmd, default=""):
    try:
        return subprocess.check_output(cmd, shell=True, stderr=subprocess.DEVNULL,
                                       text=True).strip()
    except Exception: return default

out_path = sys.argv[1]

meta = {
    "hostname":     run("hostname"),
    "timestamp":    run("date -u +%Y-%m-%dT%H:%M:%SZ"),
    "kernel":       run("uname -r"),
    "distro":       run("lsb_release -ds 2>/dev/null || cat /etc/os-release | grep PRETTY_NAME | cut -d= -f2 | tr -d '\"'"),
    "cpu_model":    run("grep 'model name' /proc/cpuinfo | head -1 | cut -d: -f2"),
    "cpu_microcode": run("grep microcode /proc/cpuinfo | head -1 | awk '{print $3}'"),
    "cpu_sockets":  run("grep 'physical id' /proc/cpuinfo | sort -u | wc -l"),
    "cpu_cores_total": run("nproc --all"),
    "isolcpus":     run("grep -oP 'isolcpus=\\S+' /proc/cmdline || echo ''"),
    "ram_gb":       run("awk '/MemTotal/{printf \"%.0f\", $2/1024/1024}' /proc/meminfo"),
    "ram_speed_mhz": run("dmidecode -t 17 2>/dev/null | grep Speed | grep -v Unknown | head -1 | awk '{print $2}'"),
    "numa_nodes":   run("numactl --hardware 2>/dev/null | grep 'available:' | awk '{print $2}'"),
    "compiler":     run("g++ --version | head -1"),
    "cmake_build_type": os.environ.get("CMAKE_BUILD_TYPE", "Release"),
    "cxx_flags":    run("cat " + os.path.expandvars("${BUILD_DIR:-build}") + "/CMakeCache.txt 2>/dev/null | grep CMAKE_CXX_FLAGS_RELEASE | cut -d= -f2"),

    "governor":     run("cpupower frequency-info -p 2>/dev/null | grep 'The governor' | awk '{print $4}'"),
    "turbo_disabled": read_file("/sys/devices/system/cpu/intel_pstate/no_turbo", "unknown"),
    "thp_defrag":   run("cat /sys/kernel/mm/transparent_hugepage/defrag 2>/dev/null | grep -oP '\\[\\K[^\\]]+'"),
    "thp_enabled":  run("cat /sys/kernel/mm/transparent_hugepage/enabled 2>/dev/null | grep -oP '\\[\\K[^\\]]+'"),
    "hugepages_total": read_file("/proc/sys/vm/nr_hugepages", "0"),
    "hugepages_free":  run("awk '/HugePages_Free/{print $2}' /proc/meminfo"),
    "swappiness":   run("sysctl -n vm.swappiness"),
    "numa_balancing": run("sysctl -n kernel.numa_balancing"),
    "irqbalance_active": run("systemctl is-active irqbalance 2>/dev/null || echo inactive"),
    "c_state_deepest_enabled": run(
        "for f in /sys/devices/system/cpu/cpu0/cpuidle/state*/disable; do "
        "  name=$(cat $(dirname $f)/name 2>/dev/null); "
        "  dis=$(cat $f 2>/dev/null); "
        "  [[ $dis == 0 ]] && echo $name; "
        "done | tail -1"),
}

with open(out_path, "w") as f:
    json.dump(meta, f, indent=2)
print(f"  Written: {out_path}")
PYEOF

BUILD_DIR="${BUILD_DIR}" python3 - "${OUT_DIR}/host_meta.json" <<'PYEOF2' 2>/dev/null || true
# second pass: fill in BUILD_DIR-specific fields
import json, os, sys
path = sys.argv[1]
with open(path) as f: meta = json.load(f)
bd = os.environ.get("BUILD_DIR", "build")
cache = os.path.join(bd, "CMakeCache.txt")
if os.path.exists(cache):
    for line in open(cache):
        if "CMAKE_CXX_FLAGS_RELEASE" in line:
            meta["cxx_flags"] = line.split("=",1)[-1].strip()
        if "CMAKE_BUILD_TYPE" in line and "CACHE" not in line:
            meta["cmake_build_type"] = line.split("=",1)[-1].strip()
with open(path, "w") as f: json.dump(meta, f, indent=2)
PYEOF2

# ─── 2. Run bench_throughput N_ITER times ────────────────────────────────────
log "Running bench_throughput × ${N_ITER} iterations (first will be discarded)..."

declare -a ITER_FILES=()

for i in $(seq 1 "${N_ITER}"); do
    RAW="${OUT_DIR}/raw_iter${i}.txt"
    log "  Iteration ${i}/${N_ITER}..."
    "${BENCH}" "${N_MESSAGES}" "${RING_CAPACITY}" 2>&1 | tee "${RAW}"
    ITER_FILES+=("${RAW}")
done

# ─── 3. Parse all iterations into results.json ───────────────────────────────
log "Parsing results..."

python3 - "${OUT_DIR}/results.json" "${ITER_FILES[@]}" <<'PYEOF3'
import json, re, sys, statistics

out_path = sys.argv[1]
iter_files = sys.argv[2:]

def parse_iter(path):
    """Parse one raw bench_throughput output file."""
    data = {}
    text = open(path).read()

    # Ring buffer SPSC section
    m = re.search(r'Throughput\s*:\s*([\d.]+)\s*M msg/s', text)
    if m: data['spsc_tput_Mmps'] = float(m.group(1))

    m = re.search(r'Latency p50\s*:\s*(\d+)\s*µs', text)
    if m: data['spsc_p50_us'] = int(m.group(1))

    m = re.search(r'Latency p99\s*:\s*(\d+)\s*µs', text)
    if m: data['spsc_p99_us'] = int(m.group(1))

    m = re.search(r'Latency p99\.9\s*:\s*(\d+)\s*µs', text)
    if m: data['spsc_p999_us'] = int(m.group(1))

    m = re.search(r'Latency mean\s*:\s*([\d.]+)\s*µs', text)
    if m: data['spsc_mean_us'] = float(m.group(1))

    # Fan-out section
    m = re.search(r'Fan-out.*\n.*Written\s*:\s*(\d+)', text)
    if m: data['fanout_written'] = int(m.group(1))

    m = re.search(r'Fan-out.*(?:\n.*){1,5}Throughput\s*:\s*([\d.]+)\s*M msg/s', text)
    if m: data['fanout_tput_Mmps'] = float(m.group(1))

    # Hash throughput section
    m = re.search(r'Hashes/sec\s*:\s*([\d.]+)\s*M/s', text)
    if m: data['hash_Mps'] = float(m.group(1))

    m = re.search(r'Ns/hash\s*:\s*([\d.]+)\s*ns', text)
    if m: data['hash_ns_per_op'] = float(m.group(1))

    return data

iters = [parse_iter(f) for f in iter_files]

# Discard first iteration (cold cache)
warm = iters[1:] if len(iters) > 1 else iters

def agg(key):
    vals = [it[key] for it in warm if key in it]
    if not vals: return {}
    return {
        'median': statistics.median(vals),
        'max':    max(vals),
        'min':    min(vals),
        'all':    vals,
    }

results = {
    'n_iterations':     len(iters),
    'n_warm_iterations': len(warm),
    'n_messages':       int(sys.argv[2].split('/')[-1]) if False else None,
    'per_iteration':    iters,
    'aggregate': {
        'spsc_tput_Mmps':   agg('spsc_tput_Mmps'),
        'spsc_p50_us':      agg('spsc_p50_us'),
        'spsc_p99_us':      agg('spsc_p99_us'),
        'spsc_p999_us':     agg('spsc_p999_us'),
        'spsc_mean_us':     agg('spsc_mean_us'),
        'fanout_tput_Mmps': agg('fanout_tput_Mmps'),
        'hash_Mps':         agg('hash_Mps'),
        'hash_ns_per_op':   agg('hash_ns_per_op'),
    },
    'raw_files': iter_files,
}

with open(out_path, 'w') as f:
    json.dump(results, f, indent=2)
print(f"  Written: {out_path}")

# Print summary
agg_r = results['aggregate']
def med(key, unit):
    d = agg_r.get(key, {})
    return f"{d.get('median','?')} {unit} (max {d.get('max','?')} {unit})"

print()
print("  ── Aggregate (median / max across warm iterations) ──────────────")
print(f"  SPSC throughput : {med('spsc_tput_Mmps', 'M msg/s')}")
print(f"  SPSC p50        : {med('spsc_p50_us', 'µs')}")
print(f"  SPSC p99        : {med('spsc_p99_us', 'µs')}")
print(f"  SPSC p999       : {med('spsc_p999_us', 'µs')}")
print(f"  Fan-out tput    : {med('fanout_tput_Mmps', 'M msg/s')}")
print(f"  HRW hash        : {med('hash_ns_per_op', 'ns/op')}")
PYEOF3

# ─── 4. Summary symlink ───────────────────────────────────────────────────────
LATEST_LINK="${SCRIPT_DIR}/results/latest"
rm -f "${LATEST_LINK}"
ln -s "${OUT_DIR}" "${LATEST_LINK}"
log "Latest results: ${LATEST_LINK} → ${OUT_DIR}"

echo ""
log "Done."
log "  results.json  : ${OUT_DIR}/results.json"
log "  host_meta.json: ${OUT_DIR}/host_meta.json"
