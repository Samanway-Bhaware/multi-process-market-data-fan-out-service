#pragma once
// ─── Control-plane shared-memory block ───────────────────────────────────────
//
// Layout in /mktdata_ctrl:
//
//   ControlBlockHeader (1 cache line)
//   ShardStatus[MAX_SHARDS]
//   SymbolEntry[MAX_SYMBOLS]   – symbol→shard assignment table
//   CommandRing                – control commands from Python → C++
//
// The Python controller maps this read-write and issues commands.
// Each shard maps it read-write and updates its own ShardStatus slot.

#include <atomic>
#include <cstdint>
#include <cstring>
#include "common/types.hpp"
#include "common/utils.hpp"

namespace mktdata {

// ─── Per-shard liveness status ───────────────────────────────────────────────
struct alignas(CACHE_LINE) ShardStatus {
    // Written by the shard process, read by control plane
    std::atomic<uint64_t> heartbeat_ns;     // last heartbeat wall-clock ns
    std::atomic<uint64_t> msgs_processed;   // total messages processed
    std::atomic<uint64_t> gaps_detected;    // total sequence gaps
    std::atomic<uint32_t> pid;              // OS PID of shard process
    std::atomic<uint32_t> state;            // 0=stopped,1=starting,2=running,3=draining
    char _pad[CACHE_LINE - 4 * sizeof(std::atomic<uint64_t>)
                          - 2 * sizeof(std::atomic<uint32_t>)];
};
static_assert(sizeof(ShardStatus) == CACHE_LINE);

// ─── Symbol → shard mapping (written by control plane, read by ingress) ──────
struct alignas(8) SymbolEntry {
    Symbol   symbol;
    uint32_t shard_id;
    uint32_t version;     // incremented on reassignment
};
static_assert(sizeof(SymbolEntry) == 24);

// ─── Control command types ────────────────────────────────────────────────────
enum class CtrlCmd : uint32_t {
    NOP              = 0,
    REASSIGN_SYMBOL  = 1,   // move symbol to a different shard
    PAUSE_SHARD      = 2,   // stop a shard from processing (drain)
    RESUME_SHARD     = 3,
    SNAPSHOT_REQUEST = 4,   // request snapshot for a symbol
    SET_CONFLATION   = 5,   // change conflation policy for a symbol
    GRACEFUL_STOP    = 6,
};

struct alignas(8) ControlCommand {
    CtrlCmd  cmd;
    uint32_t shard_id;
    Symbol   symbol;
    uint64_t arg1;          // command-specific
    uint64_t arg2;
};
static_assert(sizeof(ControlCommand) == 40);

// ─── Tiny SPSC ring for control commands ─────────────────────────────────────
static constexpr size_t CMD_RING_CAPACITY = 256;

struct alignas(CACHE_LINE) CmdRingControl {
    std::atomic<uint64_t> write_pos;
    char _pw[CACHE_LINE - 8];
    std::atomic<uint64_t> read_pos;
    char _pr[CACHE_LINE - 8];
};

struct CmdRing {
    CmdRingControl    ctrl;
    ControlCommand    slots[CMD_RING_CAPACITY];

    void init() noexcept {
        new (&ctrl) CmdRingControl{};
        ctrl.write_pos.store(0, std::memory_order_relaxed);
        ctrl.read_pos.store(0, std::memory_order_relaxed);
    }

    bool push(const ControlCommand& cmd) noexcept {
        uint64_t w = ctrl.write_pos.load(std::memory_order_relaxed);
        uint64_t r = ctrl.read_pos.load(std::memory_order_acquire);
        if (w - r >= CMD_RING_CAPACITY) return false;   // full
        slots[w & (CMD_RING_CAPACITY - 1)] = cmd;
        ctrl.write_pos.store(w + 1, std::memory_order_release);
        return true;
    }

    bool pop(ControlCommand& cmd) noexcept {
        uint64_t r = ctrl.read_pos.load(std::memory_order_relaxed);
        uint64_t w = ctrl.write_pos.load(std::memory_order_acquire);
        if (r == w) return false;   // empty
        cmd = slots[r & (CMD_RING_CAPACITY - 1)];
        ctrl.read_pos.store(r + 1, std::memory_order_release);
        return true;
    }
};

// ─── Master control block (starts at offset 0 of /mktdata_ctrl) ──────────────
struct alignas(CACHE_LINE) ControlBlockHeader {
    uint32_t magic;             // 0xDEADC0DE
    uint32_t version;           // protocol version
    uint32_t num_shards;
    uint32_t num_symbols;
    uint64_t start_time_ns;     // when the cluster was started
    char     _pad[CACHE_LINE - 4*4 - 8];
};
static_assert(sizeof(ControlBlockHeader) == CACHE_LINE);

static constexpr uint32_t CTRL_MAGIC            = 0xDEADC0DE;
static constexpr uint32_t CTRL_PROTOCOL_VERSION = 2;

// ─── Full layout ─────────────────────────────────────────────────────────────
struct ControlBlock {
    ControlBlockHeader header;
    ShardStatus        shards[MAX_SHARDS];
    SymbolEntry        symbols[MAX_SYMBOLS];
    CmdRing            cmd_ring;

    // Call once by whoever creates the SHM segment.
    void init(uint32_t num_shards, uint32_t num_symbols) noexcept {
        std::memset(this, 0, sizeof(*this));
        header.magic       = CTRL_MAGIC;
        header.version     = CTRL_PROTOCOL_VERSION;
        header.num_shards  = num_shards;
        header.num_symbols = num_symbols;
        header.start_time_ns = wall_ns();
        for (auto& s : shards) {
            new (&s) ShardStatus{};
            s.state.store(0, std::memory_order_relaxed);
        }
        cmd_ring.init();
    }

    bool valid() const noexcept { return header.magic == CTRL_MAGIC; }

    // Lookup the shard assigned to a symbol (linear scan — used only at startup).
    uint32_t shard_for(const Symbol& sym) const noexcept {
        for (uint32_t i = 0; i < header.num_symbols; ++i) {
            if (symbols[i].symbol == sym) return symbols[i].shard_id;
        }
        return UINT32_MAX;  // not found
    }
};

static constexpr size_t CONTROL_BLOCK_SIZE = sizeof(ControlBlock);

} // namespace mktdata
