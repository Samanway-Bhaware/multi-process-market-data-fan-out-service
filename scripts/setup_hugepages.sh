#!/usr/bin/env bash
# ─── Configure 2MB hugepages for SHM ring buffers (Linux only) ───────────────
# Run once as root before starting the cluster for best NUMA performance.
set -euo pipefail

[[ "$(uname)" != "Linux" ]] && { echo "Hugepages only available on Linux."; exit 0; }
[[ "${EUID}" -ne 0 ]]       && { echo "Run as root."; exit 1; }

# Number of 2MB hugepages to reserve.
# 8 shards × 16 consumers × ring_bytes ≈ 8 × 16 × 48MB = 6GB
# Err on the side of generosity; unused pages don't cost much.
HUGEPAGES="${1:-1024}"   # 1024 × 2MB = 2GB

echo "[hugepages] Reserving ${HUGEPAGES} × 2MB hugepages..."
echo "${HUGEPAGES}" > /proc/sys/vm/nr_hugepages

# Allow all processes to use hugepages (sysctl)
sysctl -w vm.hugetlb_shm_group=0

# Mount hugetlbfs if not already mounted
if ! mountpoint -q /mnt/huge 2>/dev/null; then
    mkdir -p /mnt/huge
    mount -t hugetlbfs nodev /mnt/huge
    echo "[hugepages] hugetlbfs mounted at /mnt/huge"
fi

# Verify
FREE=$(awk '/HugePages_Free/{print $2}' /proc/meminfo)
echo "[hugepages] Free hugepages: ${FREE} (reserved ${HUGEPAGES})"

# Persist across reboots
SYSCTL_CONF="/etc/sysctl.d/99-mktdata-hugepages.conf"
echo "vm.nr_hugepages = ${HUGEPAGES}" > "${SYSCTL_CONF}"
echo "[hugepages] Written to ${SYSCTL_CONF}"
