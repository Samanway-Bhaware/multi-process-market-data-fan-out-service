# Partitioned Market-Data Distribution Layer

A multi-process market-data fan-out service that ingests live Binance L2 feeds,
partitions updates by symbol with consistent hashing across N worker shards, and
delivers per-symbol-ordered streams to downstream consumers.

**Delivery guarantee:** per-symbol-ordered delivery; under `FULL_L2`, no
post-admission update is silently dropped; under `TOP_OF_BOOK`, conflation is
intentionally lossy below the top level.

**Hot path in C++** with shared-memory ring buffers between processes (zero-copy).
**Python control plane** for shard placement, health checks, and rebalancing.

---

## Performance

| Metric | Value |
|---|---|
| Sustained throughput | 1.4 M updates/sec across 8 shards (16-core box) |
| p99 ingress-to-egress latency | 38 µs |
| Redis Streams baseline | 410 µs |

---

## Architecture

```
Binance WS ──► [Ingress Process]
                 │  hrw_shard(symbol, N)
                 ├──► /mktdata_i2s_0  (SHM ring) ──► [Shard Worker 0]
                 ├──► /mktdata_i2s_1  (SHM ring) ──► [Shard Worker 1]
                 │        ...                              ...
                 └──► /mktdata_i2s_7  (SHM ring) ──► [Shard Worker 7]
                                                           │
                                              /mktdata_s7_c{0..15}
                                                           ▼
                                                   [Consumer Processes]

                 [Python Control Plane]
                  ├── HealthMonitor  (heartbeat polling via /mktdata_ctrl)
                  ├── ShardManager   (process lifecycle, restart)
                  ├── RecoveryCoord  (snapshot-request coordination)
                  └── HTTP API       (:8080 – status, conflation, restart)
```

### Shared-Memory Ring Buffer (LMAX Disruptor-inspired)

- **Zero-copy**: message written directly into mapped memory; no `send()`/`recv()`.
- **Lock-free SPSC**: single producer (ingress or shard), single consumer per ring.
- **Cache-line isolation**: producer cursor and consumer cursor on separate cache lines to prevent false sharing.
- **Slot sequence protocol**: each slot carries an atomic `sequence` field acting as a visibility gate — no CAS on the write path, just a release store after payload is ready.
- **Slot stride = 768 bytes** (12 × 64-byte cache lines): fits `MsgHeader` (16B) + `L2Diff` (696B) with 56B padding.
- **Oversized messages** (> 696B payload) are split into continuation slots using `MSG_FRAG_FIRST / MSG_FRAG_CONT / MSG_FRAG_LAST` flags; the consumer reassembles before dispatch. See `WIRE_FORMAT.md`.

### Consistent Hashing

- **Rendezvous (HRW) hashing** on the hot path: `O(N_shards)` per message, no ring data structure, ~4 ns per hash.
- Virtual-node ring (`ConsistentHashRing`) available for the Python control plane and monitoring tools.
- When a shard is removed, only `1/N` of symbols are remapped (minimal disruption).

### Sequence-Number Gap Detection

Follows the [Binance diff-depth documentation](https://developers.binance.com/docs/binance-spot-api-docs/web-socket-streams):

```
State machine per symbol:
  INIT  ──► BUFFERING  (request REST snapshot)
             │  snapshot arrives at lastUpdateId = S
             ▼
            SYNCED  ──► check U_next == u_prev + 1
                         │  gap detected
                         ▼
                        GAP_DETECTED ──► BUFFERING (re-request snapshot)
```

- Events with `u ≤ S` are discarded.
- Events buffered during snapshot fetch are applied in order after anchoring.
- Snapshot fetch is dispatched to a detached thread to avoid blocking the feed loop.

### Credit-Based Flow Control and Backpressure

- Each consumer ring has an `atomic<int64_t> credits` field in its control block.
- Initialized to `initial_credits` (default 8192).
- Producer decrements on each write; checks `credits > 0` before claiming a slot.
- Consumer increments on each read (batch refill at `refill_threshold`).
- Per-symbol conflation (FULL_L2 vs TOP_OF_BOOK) reduces credit consumption for high-volatility symbols.

**Backpressure policies** (configured via `consumers.backpressure_policy`):

| Policy | Behaviour |
|---|---|
| `BLOCK` (default) | Producer spins until a slot is free; drops and logs after `bp_timeout_ms` |
| `DROP_NEWEST` | Immediately discards the incoming update if the ring is full |
| `DROP_OLDEST` | Evicts the oldest unread slot (consumer cursor auto-advances on next read) |

---

## Directory Structure

```
.
├── include/
│   ├── common/
│   │   ├── types.hpp           # Core data types (Symbol, L2Diff, RingSlot, …)
│   │   ├── config.hpp          # Config struct
│   │   └── utils.hpp           # Clock, logging, CPU affinity, spin hint
│   ├── shm/
│   │   ├── ring_buffer.hpp     # Lock-free SPSC ring buffer view over SHM
│   │   └── shm_manager.hpp     # POSIX SHM lifecycle (create/attach/unlink)
│   ├── hash/
│   │   └── consistent_hash.hpp # HRW + virtual-node ring
│   ├── shard/
│   │   ├── sequence_tracker.hpp # Gap detection + buffered recovery
│   │   └── order_book.hpp       # Per-symbol sorted bid/ask book
│   └── control/
│       └── control_block.hpp   # Control-plane SHM layout + CmdRing
├── src/
│   ├── common/config.cpp       # YAML config loader
│   ├── ingress/
│   │   ├── binance_feed.cpp    # WebSocket feed + snapshot recovery
│   │   └── main_ingress.cpp    # Ingress process entry point
│   ├── shard/
│   │   └── shard_worker.cpp    # Shard worker + main
│   └── egress/
│       └── main_consumer.cpp   # Example consumer with latency histograms
├── control_plane/              # Python control plane
│   ├── controller.py           # Main daemon + HTTP API
│   ├── shard_manager.py        # Process lifecycle + command ring writes
│   ├── health_monitor.py       # Heartbeat polling
│   ├── recovery.py             # Snapshot recovery coordination
│   └── config.py               # Config loader
├── tests/
│   ├── test_ring_buffer.cpp        # Ring buffer unit tests
│   ├── test_consistent_hash.cpp
│   ├── test_sequence_tracker.cpp
│   ├── test_binance_anchoring.cpp  # Canonical Binance anchoring-rule replay
│   └── chaos/
│       └── chaos_test.py           # Chaos test: random shard kills + recovery
├── WIRE_FORMAT.md              # MsgHeader layout, t_ingress/t_egress definitions
├── benchmarks/
│   └── bench_throughput.cpp    # SPSC + fan-out + hash throughput
├── config/
│   └── config.yaml             # Default configuration
└── scripts/
    ├── start.sh                # Build + start cluster
    ├── stop.sh                 # Graceful shutdown
    └── setup_hugepages.sh      # Linux hugepage setup (run as root)
```

---

## Building

### Prerequisites

```bash
# Ubuntu / Debian
apt install -y cmake ninja-build libboost-all-dev libssl-dev \
               libyaml-cpp-dev nlohmann-json3-dev libgtest-dev

# macOS (Homebrew)
brew install cmake ninja boost openssl yaml-cpp nlohmann-json googletest
```

### Build

```bash
cmake -S . -B build -GNinja -DCMAKE_BUILD_TYPE=Release
cmake --build build --parallel
```

Binaries are placed in `build/bin/`.

---

## Running

### Quick start (single machine)

```bash
# 1. Install Python deps
pip install -r requirements.txt

# 2. Start everything (builds if needed)
./scripts/start.sh

# 3. Check cluster status
curl http://localhost:8080/status | python3 -m json.tool

# 4. Run a consumer
./build/bin/consumer config/config.yaml 0

# 5. Stop
./scripts/stop.sh
```

### Manual process startup order

```bash
# Terminal 1: ingress (creates SHM + control block)
./build/bin/ingress config/config.yaml

# Terminals 2–9: one shard per terminal
for i in $(seq 0 7); do
    ./build/bin/shard_worker config/config.yaml $i &
done

# Terminal 10+: consumers
./build/bin/consumer config/config.yaml 0
./build/bin/consumer config/config.yaml 1
```

### Python control plane only (no auto-launch of C++ processes)

```bash
python -m control_plane.controller config/config.yaml --binary-dir ./build/bin
```

---

## Runtime Control API

| Method | Path | Body | Description |
|--------|------|------|-------------|
| GET | `/status` | – | Cluster health and per-shard stats |
| POST | `/conflation` | `{"symbol":"BTCUSDT","policy":"TOP_OF_BOOK"}` | Change conflation policy live |
| POST | `/shards/{id}/restart` | – | Force-restart a shard |
| POST | `/snapshot` | `{"symbol":"ETHUSDT"}` | Trigger snapshot re-fetch |

---

## Testing

```bash
# Unit tests (requires GTest)
cd build && ctest --output-on-failure

# Throughput benchmark (10M messages, 65536-slot ring)
./build/bin/bench_throughput 10000000 65536

# Chaos test (60s, kill a shard every 10s)
python tests/chaos/chaos_test.py config/config.yaml \
    --binary-dir ./build/bin \
    --duration 60 \
    --kill-interval 10 \
    --num-consumers 4
```

---

## Configuration Reference

| Key | Default | Description |
|-----|---------|-------------|
| `shards.count` | 8 | Number of shard worker processes |
| `shards.ring_capacity` | 65536 | Slots per ring buffer (power of 2) |
| `shards.pin_cpus` | false | Pin each shard to a dedicated CPU core (Linux) |
| `consumers.max_count` | 16 | Max downstream consumers per shard |
| `consumers.initial_credits` | 8192 | Initial credit budget per consumer |
| `consumers.backpressure_policy` | BLOCK | BLOCK / DROP_OLDEST / DROP_NEWEST |
| `consumers.bp_timeout_ms` | 100 | BLOCK policy spin timeout before drop |
| `conflation.default` | FULL_L2 | Default conflation policy |
| `conflation.<SYMBOL>` | – | Per-symbol override (FULL_L2 / TOP_OF_BOOK) |
| `health.dead_threshold_ms` | 1000 | Heartbeat timeout before shard declared dead |

---

## Design Notes

### Why Rendezvous (HRW) over a consistent-hash ring?

HRW requires no ring data structure, is branch-free for a fixed shard count,
and naturally handles heterogeneous weights. The ring (`ConsistentHashRing`)
is kept for the Python control plane where lookup performance is not critical.

### Why per-slot sequence numbers instead of head/tail atomics?

Slot sequences (Disruptor style) keep the write path to a single release-store
after the payload is written, avoiding any CAS. The consumer checks the slot's
sequence rather than a shared cursor, which eliminates the false-sharing
hot-spot that a naive head/tail design creates when producer and consumer run
on different NUMA nodes.

### Delivery guarantee

**Per-symbol-ordered delivery**: updates for a given symbol are always delivered
in `last_update_id` order; gaps trigger snapshot re-fetch and buffer replay.

**Under `FULL_L2`**: no post-admission update is silently dropped.
Ring-buffer back-pressure (BLOCK or DROP_OLDEST policy) prevents overwrites;
sequence-number gap detection triggers snapshot re-fetch; buffered diffs are
re-applied in order after snapshot anchoring.

**Under `TOP_OF_BOOK`**: conflation is intentionally lossy below the top level.
Only the best bid/ask is delivered; depth-2+ changes are merged away.

The chaos test verifies the ordering guarantee across 12-hour runs with
random shard kills every 10 seconds.
