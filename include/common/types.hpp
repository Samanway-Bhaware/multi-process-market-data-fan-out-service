#pragma once
#include <atomic>
#include <cstdint>
#include <cstring>
#include <string_view>
#include <array>

namespace mktdata {

// ─── Constants ────────────────────────────────────────────────────────────────
static constexpr size_t CACHE_LINE       = 64;
static constexpr size_t MAX_SYMBOLS      = 512;
static constexpr size_t MAX_SHARDS       = 32;
static constexpr size_t MAX_CONSUMERS    = 64;
static constexpr size_t MAX_LEVELS       = 20;   // L2 depth per side
static constexpr size_t SYMBOL_LEN       = 16;   // bytes (null-terminated)

// ─── Fixed-width symbol ───────────────────────────────────────────────────────
struct Symbol {
    char data[SYMBOL_LEN];

    Symbol() noexcept { std::memset(data, 0, SYMBOL_LEN); }
    explicit Symbol(std::string_view s) noexcept {
        std::memset(data, 0, SYMBOL_LEN);
        std::memcpy(data, s.data(), std::min(s.size(), SYMBOL_LEN - 1));
    }
    bool operator==(const Symbol& o) const noexcept {
        return std::memcmp(data, o.data, SYMBOL_LEN) == 0;
    }
    bool operator!=(const Symbol& o) const noexcept { return !(*this == o); }
    std::string_view view() const noexcept { return {data}; }
};
static_assert(sizeof(Symbol) == SYMBOL_LEN);

// ─── Price / quantity in fixed-point (price * 1e8) ───────────────────────────
struct PriceLevel {
    int64_t price;   // fixed-point: actual_price * 1e8
    int64_t qty;     // fixed-point: actual_qty  * 1e8

    static int64_t to_fixed(double v) noexcept {
        return static_cast<int64_t>(v * 1e8 + 0.5);
    }
    double price_f() const noexcept { return price / 1e8; }
    double qty_f()   const noexcept { return qty   / 1e8; }
    bool   empty()   const noexcept { return qty == 0; }
};
static_assert(sizeof(PriceLevel) == 16);

// ─── Message types ────────────────────────────────────────────────────────────
enum class MsgType : uint8_t {
    L2_DIFF    = 1,   // incremental L2 diff from Binance @depth
    SNAPSHOT   = 2,   // full order-book snapshot
    HEARTBEAT  = 3,   // keep-alive from shard
    CONTROL    = 4,   // control-plane command
};

// ─── Conflation policy per symbol ────────────────────────────────────────────
enum class ConflationPolicy : uint8_t {
    FULL_L2      = 0,   // deliver all depth levels as-is
    TOP_OF_BOOK  = 1,   // conflate to best bid/ask only
};

// ─── L2 diff message (Binance depthUpdate event) ─────────────────────────────
// Fits entirely in a ring-buffer slot; no heap alloc on hot path.
struct alignas(8) L2Diff {
    Symbol   symbol;
    uint64_t exchange_ts_ns;      // E (event time from Binance, ms → ns)
    uint64_t recv_ts_ns;          // wall-clock at ingress receive
    uint64_t first_update_id;     // U
    uint64_t last_update_id;      // u
    uint8_t  num_bids;
    uint8_t  num_asks;
    uint8_t  _pad[6];
    PriceLevel bids[MAX_LEVELS];  // qty == 0 means removal
    PriceLevel asks[MAX_LEVELS];
};
// sizeof(L2Diff) = 16 + 8+8+8+8 + 1+1+6 + 20*16*2 = 56 + 8 + 640 = 704 bytes

static_assert(sizeof(L2Diff) == 704,
    "L2Diff size changed – update ring-buffer slot sizing");

// ─── Snapshot message (from REST /api/v3/depth) ──────────────────────────────
struct alignas(8) Snapshot {
    Symbol   symbol;
    uint64_t last_update_id;   // snapshot valid up to this update ID
    uint64_t recv_ts_ns;
    uint8_t  num_bids;
    uint8_t  num_asks;
    uint8_t  _pad[6];
    PriceLevel bids[MAX_LEVELS];
    PriceLevel asks[MAX_LEVELS];
};
static_assert(sizeof(Snapshot) == sizeof(L2Diff));  // same slot fits both

// ─── Generic message envelope written into each ring-buffer slot ──────────────
// Total hot-path message: MsgHeader + max(sizeof(L2Diff), sizeof(Snapshot))
struct alignas(8) MsgHeader {
    MsgType  type;
    uint8_t  shard_id;
    uint16_t _reserved;
    uint32_t payload_bytes;
    uint64_t ingress_ts_ns;   // timestamp stamped at first touch in ingress
};
static_assert(sizeof(MsgHeader) == 16);

// ─── Ring-buffer slot (power-of-2 aligned) ───────────────────────────────────
// Designed so that a single slot fits on 12 cache lines (768 bytes):
//   8  (sequence) + 16 (header) + 704 (payload) = 728 → pad to 768
static constexpr size_t SLOT_DATA_SIZE = sizeof(L2Diff);       // 704
static constexpr size_t SLOT_RAW_SIZE  = 8 + sizeof(MsgHeader) + SLOT_DATA_SIZE; // 728
static constexpr size_t SLOT_STRIDE    = ((SLOT_RAW_SIZE + CACHE_LINE - 1)
                                           / CACHE_LINE) * CACHE_LINE;            // 768

struct alignas(CACHE_LINE) RingSlot {
    std::atomic<uint64_t> sequence;            // Disruptor-style visibility gate
    MsgHeader             header;
    uint8_t               payload[SLOT_DATA_SIZE];
    uint8_t               _pad[SLOT_STRIDE - 8 - sizeof(MsgHeader) - SLOT_DATA_SIZE];
};
static_assert(sizeof(RingSlot) == SLOT_STRIDE,
    "RingSlot padding miscalculated");
static_assert(sizeof(RingSlot) % CACHE_LINE == 0,
    "RingSlot must be a cache-line multiple");

} // namespace mktdata
