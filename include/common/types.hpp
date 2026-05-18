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
    L2_DIFF      = 1,   // incremental L2 diff from Binance @depth
    SNAPSHOT     = 2,   // full order-book snapshot
    HEARTBEAT    = 3,   // keep-alive from shard
    CONTROL      = 4,   // control-plane command
    CONTINUATION = 5,   // continuation fragment of an oversized message (see MSG_FLAG_*)
};

// ─── MsgHeader fragment flags ─────────────────────────────────────────────────
// Single-slot messages: flags = 0, frag_count = 1.
// Multi-slot messages use these flags on the MsgHeader.flags byte:
//   First slot:        MSG_FRAG_FIRST  (type = original MsgType)
//   Middle slot(s):    MSG_FRAG_CONT   (type = CONTINUATION)
//   Last slot:         MSG_FRAG_LAST   (type = CONTINUATION)
// frag_count is set identically on all slots so any slot can report total count.
static constexpr uint8_t MSG_FRAG_FIRST = 0x01;
static constexpr uint8_t MSG_FRAG_CONT  = 0x02;
static constexpr uint8_t MSG_FRAG_LAST  = 0x04;

// ─── Conflation policy per symbol ────────────────────────────────────────────
enum class ConflationPolicy : uint8_t {
    FULL_L2      = 0,   // deliver all depth levels as-is; no post-admission drop
    TOP_OF_BOOK  = 1,   // deliver best bid/ask only; sub-top levels are intentionally
                        // conflated (lossy below the top level by design)
};

// ─── L2 diff message (Binance depthUpdate event) ─────────────────────────────
// Fits entirely in a ring-buffer slot; no heap alloc on hot path.
struct alignas(8) L2Diff {
    Symbol   symbol;              // 16
    uint64_t exchange_ts_ns;      //  8  E (event time from Binance, ms → ns)
    uint64_t ingress_ts_ns;       //  8  t_ingress: wall-clock stamped at WebSocket recv
                                  //     before JSON parse. See MDFO_STAMP_INGRESS().
    uint64_t first_update_id;     //  8  U
    uint64_t last_update_id;      //  8  u
    uint8_t  num_bids;            //  1
    uint8_t  num_asks;            //  1
    uint8_t  _pad[6];             //  6
    PriceLevel bids[MAX_LEVELS];  // 320  qty == 0 means removal
    PriceLevel asks[MAX_LEVELS];  // 320
};
// sizeof = 16 + (8+8+8+8) + (1+1+6) + (20*16 + 20*16) = 56 + 640 = 696

static_assert(sizeof(L2Diff) == 696,
    "L2Diff size changed – update SLOT_DATA_SIZE and WIRE_FORMAT.md");

// ─── Snapshot message (from REST /api/v3/depth) ──────────────────────────────
// Padded with two reserved uint64s so its data section aligns exactly with
// L2Diff's, allowing both to be stored in the same SLOT_DATA_SIZE payload area.
struct alignas(8) Snapshot {
    Symbol   symbol;              // 16
    uint64_t last_update_id;      //  8  snapshot valid up to this update ID
    uint64_t ingress_ts_ns;       //  8  t_ingress at snapshot receipt
    uint64_t _hdr_reserved[2];    // 16  padding to match L2Diff header size
    uint8_t  num_bids;            //  1
    uint8_t  num_asks;            //  1
    uint8_t  _pad[6];             //  6
    PriceLevel bids[MAX_LEVELS];  // 320
    PriceLevel asks[MAX_LEVELS];  // 320
};
// sizeof = 16 + (8+8+16) + (1+1+6) + 640 = 696
static_assert(sizeof(Snapshot) == sizeof(L2Diff),
    "Snapshot must equal sizeof(L2Diff) so both fit in SLOT_DATA_SIZE");

// ─── Generic message envelope written into each ring-buffer slot ──────────────
// Total hot-path message: MsgHeader + max(sizeof(L2Diff), sizeof(Snapshot))
//
// Wire-format layout: see WIRE_FORMAT.md
struct alignas(8) MsgHeader {
    MsgType  type;
    uint8_t  shard_id;
    uint8_t  flags;         // MSG_FRAG_* bits; 0 for single-slot messages
    uint8_t  frag_count;    // total number of slots in this message chain (1 for singles)
    uint32_t payload_bytes; // bytes in THIS slot's payload[] area
    uint64_t ingress_ts_ns; // t_ingress: copied from L2Diff.ingress_ts_ns;
                            // stamped by MDFO_STAMP_INGRESS() at WebSocket recv.
};
static_assert(sizeof(MsgHeader) == 16);

// ─── Ring-buffer slot (power-of-2 aligned) ───────────────────────────────────
// A single slot spans 12 cache lines (768 bytes):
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
