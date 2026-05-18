# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

---

## Build Commands

```bash
# Configure (Release)
cmake -S . -B build -GNinja -DCMAKE_BUILD_TYPE=Release

# Configure (Debug + ASan/UBSan)
cmake -S . -B build -GNinja -DCMAKE_BUILD_TYPE=Debug

# Build everything
cmake --build build --parallel

# Run all unit tests
cd build && ctest --output-on-failure

# Run a single test binary directly
./build/test_binance_anchoring
./build/test_ring_buffer
./build/test_sequence_tracker
./build/test_consistent_hash
```

### macOS notes
- `librt` is not used on macOS; the CMakeLists handles this with `$<$<NOT:$<PLATFORM_ID:Darwin>>:rt>`.
- `pin_thread_to_cpu()` is a no-op on macOS (no `pthread_setaffinity_np`).
- Set `shards.pin_cpus: false` and `shards.use_hugepages: false` in config when running locally.

### Dependencies
Boost 1.81+ (Beast/ASIO), OpenSSL, yaml-cpp, nlohmann\_json 3.10+, GTest (optional, for tests).

---

## Process Startup Order

SHM segments are created by their producer; consumers must start after. Always start in this order:

```bash
./build/ingress config/config.yaml          # creates /mktdata_ctrl + /mktdata_i2s_{N}
./build/shard_worker config/config.yaml 0   # attaches ingress ring, creates /mktdata_s0_c{M}
# ... one shard_worker per shard_id
./build/consumer config/config.yaml 0       # attaches shard→consumer rings
```

---

## Architecture

### Process topology

```
Binance WSS ──► [ingress]  ──/mktdata_i2s_{N}──►  [shard_worker N]  ──/mktdata_sN_c{M}──►  [consumer M]
                    │                                       │
              [Python control plane]  ◄──── /mktdata_ctrl ────────────────────────────────
```

Every arrow is a POSIX SHM ring buffer. No sockets, no pipes, no `send()`/`recv()` on the hot path.

### Shared-memory ring buffer (`include/shm/ring_buffer.hpp`)

LMAX Disruptor-style SPSC ring. Each slot is 768 bytes (12 cache lines):
- `atomic<uint64_t> sequence` — visibility gate; producer stores `pos+1` (release) after writing payload; consumer loads and checks for `pos+1`.
- `MsgHeader` (16 bytes) — type, shard_id, flags (fragmentation), frag_count, payload_bytes, ingress_ts_ns.
- `payload[696]` — L2Diff or Snapshot body.

`RingBufferControl` sits at offset 0 of the SHM segment and holds 6 isolated cache lines: write\_cursor, read\_cursor, credits, producer\_heartbeat\_ns, and drop counters. ABI version is checked in `attach()`; mismatch throws.

**Credit-based flow control**: producer calls `credits.fetch_sub(1)` on write; consumer calls `credits.fetch_add(1)` on read. When credits hit zero, the backpressure policy fires (BLOCK / DROP\_NEWEST / DROP\_OLDEST). Configured via `consumers.backpressure_policy` and `consumers.bp_timeout_ms`.

**Fragmentation**: payloads > 696 bytes are split into continuation slots using `MSG_FRAG_FIRST / MSG_FRAG_CONT / MSG_FRAG_LAST` flags. `write_message()` pre-claims all N slots before writing any; consumers reassemble via `frag_buf`. Current message types (L2Diff = 696 bytes) always fit in one slot.

### Symbol routing (`include/hash/consistent_hash.hpp`)

Hot path: `hrw_shard(symbol, N)` — Rendezvous (HRW) hashing, O(N) with N≤32. No data structure; thread-safe; ~4 ns. Uses MurmurHash3 finalizer mix with per-shard seeds.

`ConsistentHashRing` (virtual-node ring) is used only by the Python control plane for display/rebalancing — never on the hot path.

### Sequence gap detection (`include/shard/sequence_tracker.hpp`)

Per-symbol state machine: INIT → BUFFERING → SYNCED → GAP\_DETECTED → BUFFERING.

Implements the exact Binance anchoring rule after a REST snapshot at `lastUpdateId = S`:
1. Discard buffered events with `u ≤ S`.
2. First kept event must satisfy `U ≤ S+1` (u ≥ S+1 guaranteed by step 1).
3. Apply kept events; `expected_next = S+1`.
4. In SYNCED: each event must have `U == expected_next`; stale events (`u < expected_next`) are silently discarded; gaps trigger re-entry to BUFFERING.

### Ingress process (`src/ingress/`)

`BinanceFeed` connects to `wss://stream.binance.com:9443/stream?streams=<sym>@depth/...` using Boost.Beast over TLS. The inner read loop:
```
ws.read(buf)
MDFO_STAMP_INGRESS(t_ingress)   ← wall_ns(), before JSON parse
on_message(msg, t_ingress)
```
`t_ingress` is written into both `L2Diff.ingress_ts_ns` and `MsgHeader.ingress_ts_ns` and **never overwritten** as the message flows through all rings. Snapshot fetches (`GET /api/v3/depth`) are dispatched to detached threads to avoid blocking the feed loop.

### Shard worker (`src/shard/shard_worker.cpp`)

Each shard runs a tight spin loop: drain ingress ring → apply diffs to `OrderBook` → deliver to all consumer rings. Per-symbol `SymbolSequenceTracker` validates continuity; snapshot requests are pushed onto the control-block `CmdRing` for the ingress process to service. Backpressure policy (BLOCK/DROP\_OLDEST/DROP\_NEWEST) is applied per consumer egress ring in `deliver_update()`.

### Consumer (`src/egress/main_consumer.cpp`)

Reference consumer: attaches to all `N_shards` egress rings for its consumer\_id, drains in round-robin, stamps `MDFO_STAMP_EGRESS(t_egress)` immediately after `try_peek()` returns non-null (before any copy), computes `latency = t_egress - slot->header.ingress_ts_ns`, and prints p50/p99/p999 every 5 s. Handles fragmented messages via per-shard `frag_buf`.

### Control block (`include/control/control_block.hpp`)

`/mktdata_ctrl` contains a `ControlBlock` struct: header (magic `0xDEADC0DE`, protocol version 2), `ShardStatus[MAX_SHARDS]` (heartbeat, msgs\_processed, pid, state — one cache line each), `SymbolEntry[MAX_SYMBOLS]` (symbol→shard table), and a 256-slot SPSC `CmdRing` for Python→C++ commands.

---

## Key Types (`include/common/types.hpp`)

- `Symbol` — 16-byte null-padded fixed-width symbol name.
- `PriceLevel` — `{int64 price, int64 qty}` in fixed-point ×1e8; `qty==0` means removal.
- `L2Diff` / `Snapshot` — both 696 bytes; same layout so `sizeof(Snapshot) == sizeof(L2Diff)`.
- `MsgHeader` — 16 bytes; `ingress_ts_ns` is the end-to-end latency anchor.
- `RingSlot` — 768 bytes (12 cache lines); `static_assert` enforces this.
- `SLOT_DATA_SIZE = sizeof(L2Diff) = 696`.

Prices use `int64_t` fixed-point (×1e8). Fast path conversion is `std::stod` + `llround`; replace with a custom decimal parser for production to eliminate fp rounding.

---

## Delivery Guarantee

- **Per-symbol-ordered delivery** in all modes.
- **FULL\_L2**: no post-admission update is silently dropped (enforced by backpressure policy + gap detection + snapshot recovery).
- **TOP\_OF\_BOOK**: intentionally lossy below the top level — sub-top depth levels are conflated away.

---

## Timestamp Macros

- `MDFO_STAMP_INGRESS(var)` — expands to `uint64_t var = wall_ns()`. Place immediately after `ws.read()`, before JSON parse.
- `MDFO_STAMP_EGRESS(var)` — expands to `uint64_t var = now_ns()`. Place immediately after `ring.try_peek()` returns non-null.
- Latency: `t_egress - slot->header.ingress_ts_ns` (valid on a single host; both clocks tick at the same rate).

See `WIRE_FORMAT.md` for slot layout, field offsets, and the full fragmentation protocol.

---

## Adding a New Symbol

1. Add the symbol string to `ingress.symbols` in `config/config.yaml`.
2. Optionally add a conflation override under `conflation:`.
3. Restart the ingress process; shard assignment is deterministic (HRW).

## Changing Shard Count

Shard count is fixed at startup — changing it remaps all symbols and requires a full restart of all processes. SHM segments from the old run must be cleaned up (`scripts/stop.sh` calls `unlink_all_segments`).
