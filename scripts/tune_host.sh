#!/usr/bin/env bash
# ─── Idempotent host-tuning script for mktdata benchmark host ─────────────────
#
# Safe to run multiple times; each section checks current state before acting.
# Must run as root.  Survives across reboots via /etc/sysctl.d/ entries.
#
# Usage:
#   sudo scripts/tune_host.sh [--isolated-cpus <range>] [--hugepages <N>]
#
# Options:
#   --isolated-cpus   CPU list to *skip* for IRQ affinity (default: none;
#                     set to match the isolcpus= kernel parameter)
#   --hugepages       Number of 2 MB hugepages to allocate (default: 1024)

set -euo pipefail

[[ "$(uname)" == "Linux" ]] || { echo "[tune] Only Linux is supported."; exit 0; }
[[ "${EUID}" -eq 0 ]]       || { echo "[tune] Must run as root."; exit 1; }

# ─── Argument defaults ────────────────────────────────────────────────────────
ISOLATED_CPUS=""
HUGEPAGES=1024

while [[ $# -gt 0 ]]; do
    case "$1" in
        --isolated-cpus) ISOLATED_CPUS="$2"; shift 2 ;;
        --hugepages)     HUGEPAGES="$2";     shift 2 ;;
        *) echo "Unknown option: $1"; exit 1 ;;
    esac
done

SYSCTL_CONF="/etc/sysctl.d/99-mktdata-perf.conf"
CPUFREQ_CONF="/etc/default/cpupower"
LOG_PREFIX="[tune_host]"

log()  { echo "${LOG_PREFIX} $*"; }
done_() { echo "${LOG_PREFIX} ✓ $*"; }
skip() { echo "${LOG_PREFIX} - $* (already set)"; }

# ─── 1. CPU frequency governor: performance ──────────────────────────────────
log "Setting CPU governor to 'performance'..."
if command -v cpupower &>/dev/null; then
    cpupower frequency-set -g performance
    done_ "governor=performance"
elif [[ -d /sys/devices/system/cpu/cpu0/cpufreq ]]; then
    for f in /sys/devices/system/cpu/cpu*/cpufreq/scaling_governor; do
        echo performance > "$f"
    done
    done_ "governor=performance (via sysfs)"
else
    log "WARNING: cpupower not found and no cpufreq sysfs – skipping governor."
fi

# Disable turbo boost (Intel pstate)
if [[ -f /sys/devices/system/cpu/intel_pstate/no_turbo ]]; then
    CURRENT=$(cat /sys/devices/system/cpu/intel_pstate/no_turbo)
    if [[ "${CURRENT}" == "0" ]]; then
        echo 1 > /sys/devices/system/cpu/intel_pstate/no_turbo
        done_ "turbo boost disabled"
    else
        skip "turbo boost already disabled"
    fi
fi

# Disable AMD boost
if [[ -f /sys/devices/system/cpu/cpufreq/boost ]]; then
    echo 0 > /sys/devices/system/cpu/cpufreq/boost
    done_ "AMD boost disabled"
fi

# ─── 2. Disable C-states beyond C1 ───────────────────────────────────────────
log "Disabling C-states deeper than C1..."
if command -v cpupower &>/dev/null; then
    cpupower idle-set -D 1   # disable states with latency > 1 (C2+)
    done_ "C2+ idle states disabled via cpupower"
elif ls /sys/devices/system/cpu/cpu0/cpuidle/state*/disable &>/dev/null 2>&1; then
    for cpu_dir in /sys/devices/system/cpu/cpu*/cpuidle; do
        state_idx=0
        for state_dir in "${cpu_dir}"/state*/; do
            name_file="${state_dir}name"
            [[ -f "${name_file}" ]] || continue
            name=$(cat "${name_file}")
            # Keep POLL and C1/C1E; disable everything deeper
            if [[ "${name}" =~ ^(POLL|C0|C1|C1E)$ ]]; then
                echo 0 > "${state_dir}disable" 2>/dev/null || true
            else
                echo 1 > "${state_dir}disable" 2>/dev/null || true
                (( state_idx++ )) || true
            fi
        done
    done
    done_ "C-states disabled via sysfs (${state_idx}+ states per CPU)"
else
    log "WARNING: Neither cpupower nor cpuidle sysfs found – C-states not modified."
fi

# ─── 3. Allocate 2 MB hugepages ───────────────────────────────────────────────
log "Allocating ${HUGEPAGES} × 2 MB hugepages..."
CURRENT_HP=$(awk '/HugePages_Total/{print $2}' /proc/meminfo)
if [[ "${CURRENT_HP}" -ge "${HUGEPAGES}" ]]; then
    skip "hugepages already allocated (have ${CURRENT_HP}, want ${HUGEPAGES})"
else
    echo "${HUGEPAGES}" > /proc/sys/vm/nr_hugepages
    # Persist across reboots
    mkdir -p "$(dirname "${SYSCTL_CONF}")"
    # Idempotent: replace or add the hugepages line
    if grep -q "^vm.nr_hugepages" "${SYSCTL_CONF}" 2>/dev/null; then
        sed -i "s/^vm.nr_hugepages.*/vm.nr_hugepages = ${HUGEPAGES}/" "${SYSCTL_CONF}"
    else
        echo "vm.nr_hugepages = ${HUGEPAGES}" >> "${SYSCTL_CONF}"
    fi
    FREE_HP=$(awk '/HugePages_Free/{print $2}' /proc/meminfo)
    done_ "hugepages: total=$(cat /proc/sys/vm/nr_hugepages) free=${FREE_HP}"
fi

# ─── 4. Disable transparent hugepages defrag ─────────────────────────────────
log "Disabling transparent hugepage defrag..."
THP_DEFRAG=/sys/kernel/mm/transparent_hugepage/defrag
THP_ENABLED=/sys/kernel/mm/transparent_hugepage/enabled
if [[ -f "${THP_DEFRAG}" ]]; then
    CURRENT=$(cat "${THP_DEFRAG}" | grep -oP '\[\K[^\]]+')
    if [[ "${CURRENT}" != "never" ]]; then
        echo never > "${THP_DEFRAG}"
        done_ "THP defrag=never"
    else
        skip "THP defrag already=never"
    fi
fi
if [[ -f "${THP_ENABLED}" ]]; then
    CURRENT=$(cat "${THP_ENABLED}" | grep -oP '\[\K[^\]]+')
    if [[ "${CURRENT}" != "never" ]]; then
        echo never > "${THP_ENABLED}"
        done_ "THP enabled=never"
    else
        skip "THP enabled already=never"
    fi
fi

# Persist THP settings via rc.local-style udev or systemd tmpfiles (best-effort)
if [[ -d /etc/rc.local.d ]] || [[ -f /etc/rc.local ]]; then
    log "Persisting THP settings in /etc/rc.local (best-effort)..."
    RC=/etc/rc.local
    [[ -f "${RC}" ]] || { echo "#!/bin/sh"; echo "exit 0"; } > "${RC}"
    chmod +x "${RC}"
    grep -q "transparent_hugepage/defrag" "${RC}" || \
        sed -i "/^exit 0/i echo never > /sys/kernel/mm/transparent_hugepage/defrag\necho never > /sys/kernel/mm/transparent_hugepage/enabled" "${RC}"
fi

# ─── 5. Sysctl knobs ──────────────────────────────────────────────────────────
log "Applying sysctl performance knobs..."

declare -A SYSCTL_WANT=(
    ["vm.swappiness"]="1"
    ["kernel.numa_balancing"]="0"
    ["net.core.busy_read"]="50"
    ["net.core.busy_poll"]="50"
    ["kernel.sched_min_granularity_ns"]="10000000"
    ["kernel.sched_wakeup_granularity_ns"]="15000000"
)

mkdir -p "$(dirname "${SYSCTL_CONF}")"
[[ -f "${SYSCTL_CONF}" ]] || touch "${SYSCTL_CONF}"

for key in "${!SYSCTL_WANT[@]}"; do
    val="${SYSCTL_WANT[$key]}"
    # Check live value
    current=$(sysctl -n "${key}" 2>/dev/null || echo "")
    if [[ "${current}" == "${val}" ]]; then
        skip "${key}=${val}"
        continue
    fi
    sysctl -w "${key}=${val}" > /dev/null 2>&1 || {
        log "WARNING: sysctl ${key} not available – skipping."
        continue
    }
    # Persist: replace or append
    if grep -q "^${key}" "${SYSCTL_CONF}" 2>/dev/null; then
        sed -i "s|^${key}.*|${key} = ${val}|" "${SYSCTL_CONF}"
    else
        echo "${key} = ${val}" >> "${SYSCTL_CONF}"
    fi
    done_ "${key}=${val}"
fi

# ─── 6. IRQ affinity: move all IRQs off isolated CPUs ─────────────────────────
if [[ -n "${ISOLATED_CPUS}" ]]; then
    log "Setting IRQ affinity to avoid isolated CPUs: ${ISOLATED_CPUS}..."

    # Build a hex bitmask for all CPUs *except* the isolated range.
    TOTAL_CPUS=$(nproc --all)
    # Python does the bit-arithmetic; it's always present on a modern distro.
    ALL_MASK=$(python3 -c "print(hex((1<<${TOTAL_CPUS})-1))")
    ISOLATED_MASK=$(python3 - <<EOF
isolated = "${ISOLATED_CPUS}"
mask = 0
for part in isolated.split(","):
    if "-" in part:
        a, b = map(int, part.split("-"))
        for i in range(a, b+1):
            mask |= (1 << i)
    else:
        mask |= (1 << int(part))
total = ${TOTAL_CPUS}
full = (1 << total) - 1
allowed = full & ~mask
print(hex(allowed))
EOF
)
    if [[ "${ISOLATED_MASK}" == "0x0" ]]; then
        log "WARNING: isolated CPUs cover all cores – IRQ affinity not changed."
    else
        for f in /proc/irq/*/smp_affinity; do
            echo "${ISOLATED_MASK#0x}" > "$f" 2>/dev/null || true
        done
        # Disable irqbalance if running
        if systemctl is-active --quiet irqbalance 2>/dev/null; then
            systemctl stop irqbalance
            systemctl disable irqbalance
            done_ "irqbalance stopped and disabled"
        fi
        done_ "IRQ affinity mask=${ISOLATED_MASK} (off isolated ${ISOLATED_CPUS})"
    fi
else
    log "No --isolated-cpus provided; skipping IRQ affinity step."
fi

# ─── 7. NUMA: disable automatic balancing ────────────────────────────────────
if [[ -f /proc/sys/kernel/numa_balancing ]]; then
    CURRENT=$(cat /proc/sys/kernel/numa_balancing)
    if [[ "${CURRENT}" != "0" ]]; then
        echo 0 > /proc/sys/kernel/numa_balancing
        done_ "NUMA balancing disabled"
    else
        skip "NUMA balancing already disabled"
    fi
fi

# ─── Summary ─────────────────────────────────────────────────────────────────
echo ""
echo "────────────────────────────────────────────────────────────"
echo "${LOG_PREFIX} Tuning complete.  Verify with:"
echo "  cpupower frequency-info -p"
echo "  cpupower idle-info"
echo "  grep HugePages /proc/meminfo"
echo "  sysctl vm.swappiness kernel.numa_balancing"
echo "  cat /sys/kernel/mm/transparent_hugepage/{enabled,defrag}"
echo "────────────────────────────────────────────────────────────"
