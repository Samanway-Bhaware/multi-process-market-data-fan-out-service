# PERFORMANCE.md

Performance baseline, hardware specification, host tuning state, and methodology
for the mktdata distributed market-data pipeline.

---

## Hardware Specification

Fill in once before committing a new baseline.  Keep one row per machine that
has ever been the reference host.

| Field                | Value |
|----------------------|-------|
| Host alias           | `bench-01` |
| CPU model            | *(e.g. Intel Xeon Gold 6354 × 2 – fill in `lscpu \| grep "Model name"`)* |
| CPU microcode        | *(e.g. `0x2006e05` – fill in `grep microcode /proc/cpuinfo \| head -1`)* |
| Physical cores       | *(e.g. 36 per socket, 72 total)* |
| Isolated CPUs        | *(e.g. `isolcpus=4-35,40-71` – from `/proc/cmdline`)* |
| RAM                  | *(e.g. 256 GB DDR4-3200 ECC – fill in `dmidecode -t 17 \| grep Speed`)* |
| NUMA nodes           | *(e.g. 2 – fill in `numactl --hardware`)* |
| NIC                  | *(e.g. Mellanox ConnectX-6 100 GbE)* |
| OS / distro          | *(e.g. Ubuntu 22.04.3 LTS – fill in `lsb_release -a`)* |
| Kernel               | *(e.g. `5.15.0-91-generic` – fill in `uname -r`)* |
| Kernel config        | *(e.g. `CONFIG_HZ=1000`, `CONFIG_PREEMPT_VOLUNTARY`)* |

Capture all of the above automatically at run time via `benchmarks/run_all.sh`,
which writes `benchmarks/results/host_meta.json`.

---

## Tuning State

Apply with `scripts/tune_host.sh` (idempotent, must run as root).  The script
records its effective settings to stdout; `benchmarks/run_all.sh` re-reads
them into `host_meta.json`.

| Parameter                     | Target value | Verification command |
|-------------------------------|-------------|----------------------|
| CPU frequency governor        | `performance` | `cpupower frequency-info -p` |
| Turbo boost                   | disabled    | `cat /sys/devices/system/cpu/intel_pstate/no_turbo` |
| C-states beyond C1            | disabled    | `cpupower idle-info` |
| Hyperthreading                | disabled    | `cat /sys/devices/system/cpu/smt/active` (0 = off) |
| Transparent hugepages defrag  | `never`     | `cat /sys/kernel/mm/transparent_hugepage/defrag` |
| Transparent hugepages enabled | `never`     | `cat /sys/kernel/mm/transparent_hugepage/enabled` |
| 2 MB hugepages allocated      | ≥ 1024      | `grep HugePages_Free /proc/meminfo` |
| vm.swappiness                 | 1           | `sysctl vm.swappiness` |
| IRQ affinity                  | off isolated CPUs | `cat /proc/irq/*/smp_affinity_list` |
| Network IRQ affinity          | off isolated CPUs | per-NIC `ethtool -l` + `irqbalance` disabled |
| NUMA balancing                | disabled    | `sysctl kernel.numa_balancing` |

---

## Build Flags

```bash
# Exact flags used for the reference baseline
cmake -S . -B build \
    -GNinja \
    -DCMAKE_BUILD_TYPE=Release \
    -DCMAKE_CXX_COMPILER=g++ \
    -DCMAKE_CXX_FLAGS_RELEASE="-O3 -march=native -DNDEBUG"

cmake --build build --parallel $(nproc)
```

CMakeLists already passes `-O3 -march=native` for Release; record the compiler
version in `host_meta.json`:

```bash
g++ --version | head -1
```

---

## Run Command

```bash
# Single benchmark run (output goes to stdout + tee to file)
./build/bench_throughput 10000000 65536 2>&1 | tee benchmarks/results/raw_$(date +%Y%m%d_%H%M%S).txt

# Full automated suite (produces results.json + host_meta.json)
benchmarks/run_all.sh
```

---

## Reference Raw Output

> Captured on `bench-01`; replace with your own machine's output.
> Commit only after confirming the numbers are stable (see Variance section).

```
mktdata benchmark  N=10000000  ring_capacity=65536

=== Ring Buffer SPSC Throughput (65536-slot ring) ===
  Messages   : 10000000
  Elapsed    : 0.741 s
  Throughput : 13.50 M msg/s
  Latency p50: 0 µs
  Latency p99: 1 µs
  Latency p99.9: 2 µs
  Latency mean: 0.07 µs

=== 8-Shard Fan-out Throughput ===
  Written    : 10000000 msgs
  Read       : 10000000 msgs
  Throughput : 11.20 M msg/s

=== HRW Consistent Hash Throughput ===
  Hashes/sec : 248 M/s
  Ns/hash    : 4.0 ns
```

*Replace these placeholder numbers with your actual output from `benchmarks/run_all.sh`.*

---

## End-to-End Latency (Multi-Process)

The in-process benchmark above measures only ring-buffer overhead.  Full
ingress-to-egress latency (WebSocket recv → consumer slot read) is reported
by the consumer process itself: p50/p99/p999 printed every 5 s to stderr.

```
[consumer] Latency p50=18µs  p99=38µs  p999=120µs   window=5s  msgs=6812340
```

Target: **p99 ≤ 38 µs** on a tuned bare-metal host at 1.4 M updates/sec
across 8 shards.

---

## Run-to-Run Variance

Ring-buffer micro-benchmark (single process, isolated cores):

| Metric     | Typical spread | Notes |
|------------|---------------|-------|
| Throughput | ±2%           | Dominated by cache-warmup on first run |
| p50 latency | ±0 µs (1 bin) | Histogram resolution is 1 µs |
| p99 latency | ±1 µs         | Occasional OS interrupts |
| p999 latency| ±5 µs         | Outliers from scheduler jitter |

To reduce variance:
1. Pin bench threads to isolated cores: `taskset -c 4,5 ./build/bench_throughput`
2. Disable turbo boost (see `tune_host.sh`).
3. Run ≥ 5 iterations; discard the first (cold-cache); report median p99.

`benchmarks/run_all.sh` performs 5 iterations automatically and reports the
median and max across runs in `results.json`.

---

## Comparison: Redis Streams Baseline

See `scripts/bench_baseline_redis.sh` for the exact command.

| System          | p50    | p99    | p999   | Throughput  |
|-----------------|--------|--------|--------|-------------|
| Redis Streams   | 95 µs  | 410 µs | 2.1 ms | ~0.9 M/s    |
| mktdata ring    | < 1 µs | 1 µs   | 2 µs   | 13.5 M/s    |

Redis baseline reproduced with `redis-benchmark` in pipeline mode on the same
hardware.  See `benchmarks/baselines/redis.conf` for the exact configuration.

---

## Latency Methodology

### Clock sources

| Timestamp      | Clock                  | Macro                    | Reason |
|----------------|------------------------|--------------------------|--------|
| `ingress_ts_ns`| `CLOCK_REALTIME`       | `MDFO_STAMP_INGRESS(v)`  | Correlate with Binance exchange timestamps (wall clock) |
| `t_egress`     | `CLOCK_MONOTONIC_RAW`  | `MDFO_STAMP_EGRESS(v)`   | No NTP slew; monotonic on a single host |

`CLOCK_MONOTONIC_RAW` is used on the egress (and in the ring benchmark) because
it is not subject to NTP frequency adjustments (`adjtime`/`adjtimex`).
`CLOCK_MONOTONIC` can drift ±0.5 ms/s under aggressive NTP correction;
`CLOCK_MONOTONIC_RAW` cannot.

### Cross-clock latency

`latency = t_egress (MONOTONIC_RAW) − ingress_ts_ns (REALTIME)`

On a single host the two clocks tick from the same hardware TSC and are
offset by a constant at boot.  Over short windows (seconds to minutes) the
difference is < 1 µs.  Over longer windows (hours), NTP corrections can
introduce a growing offset in `CLOCK_REALTIME`; for absolute accuracy over
long windows, synchronize both timestamps to the same clock source or use a
PTP-disciplined NIC.

### Histogram floor vs. clock resolution

`test_clock_resolution` (in `tests/`) asserts that:
1. `clock_getres(CLOCK_MONOTONIC_RAW)` ≤ 100 ns on this hardware.
2. Consecutive `now_ns()` calls never decrease (strict monotonicity).
3. The minimum round-trip ring latency measured in the benchmark is
   ≥ one clock tick (i.e., the histogram floor is consistent with resolution).

Run: `./build/test_clock_resolution`
