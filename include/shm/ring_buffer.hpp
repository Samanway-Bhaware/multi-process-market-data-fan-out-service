#pragma once
// ─── Lock-free SPSC ring buffer in POSIX shared memory ───────────────────────
//
// Layout of a single SHM segment:
//
//   [ RingBufferControl (6 × 64-byte cache lines) ]
//   [ RingSlot[0] ][ RingSlot[1] ] ... [ RingSlot[N-1] ]
//
// Visibility protocol (LMAX Disruptor-inspired):
//
//   Initial state: slot[i].sequence = i
//
//   Producer claims slot at position P:
//     1. Load slot[P & mask].sequence (acquire).
//        If != P  →  ring is full, apply backpressure policy.
//     2. Advance write_cursor P → P+1 (relaxed; single producer).
//     3. Write payload into slot.
//     4. Store slot.sequence = P+1  (release)  ← makes data visible.
//
//   Consumer reads slot at position C (consumer owns uint64_t cursor locally):
//     1. Load slot[C & mask].sequence (acquire).
//        If == C+1       → slot published; read and commit.
//        If == C+capacity → slot was evicted by DROP_OLDEST; advance cursor.
//        Otherwise       → nothing yet; spin/yield.
//     2. After reading, commit_read(C) recycles the slot and grants credit.
//
//   Credit-based flow control:
//     - credits is initialized by the caller (e.g. 8192).
//     - Producer decrements before publishing; consumer increments on commit.
//     - BLOCK policy spins on credits; DROP_* policies act immediately.
//
// ABI versioning:
//   RingBufferControl.abi_version must equal RING_ABI_VERSION.
//   attach() throws std::runtime_error on mismatch, preventing silent
//   corruption when old consumers map new rings.
//
// Oversized messages (> SLOT_DATA_SIZE bytes):
//   write_message() splits the payload across consecutive continuation slots.
//   See MSG_FRAG_* flags in types.hpp and WIRE_FORMAT.md.

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <cassert>
#include <stdexcept>
#include <algorithm>
#include <new>
#include "common/types.hpp"
#include "common/utils.hpp"

namespace mktdata {

// Bump this whenever RingBufferControl layout or slot wire format changes.
static constexpr uint32_t RING_ABI_VERSION = 2;

// ─── Control block (offset 0 of the SHM segment) ─────────────────────────────
// Cache-line layout:
//   [0]   metadata  (capacity, slot_stride, abi_version, _meta_pad)
//   [1]   write_cursor + padding
//   [2]   read_cursor  + padding
//   [3]   credits      + padding
//   [4]   producer_heartbeat_ns + padding
//   [5]   drop counters (bp_drops_newest, bp_drops_oldest) + padding
struct alignas(CACHE_LINE) RingBufferControl {
    // Cache line 0: static metadata (written once, read-only thereafter)
    uint64_t capacity;        // number of slots; must be a power of 2
    uint64_t slot_stride;     // sizeof(RingSlot)
    uint32_t abi_version;     // must equal RING_ABI_VERSION; checked in attach()
    uint32_t _meta_pad;
    char     _meta_fill[CACHE_LINE - 8 - 8 - 4 - 4]; // pad first cache line to 64B

    // Cache line 1: producer cursor
    alignas(CACHE_LINE) std::atomic<uint64_t> write_cursor;
    char _pw[CACHE_LINE - sizeof(std::atomic<uint64_t>)];

    // Cache line 2: consumer cursor (written by consumer for fill-level monitoring)
    alignas(CACHE_LINE) std::atomic<uint64_t> read_cursor;
    char _pr[CACHE_LINE - sizeof(std::atomic<uint64_t>)];

    // Cache line 3: application-level flow-control credits
    alignas(CACHE_LINE) std::atomic<int64_t> credits;
    char _pc[CACHE_LINE - sizeof(std::atomic<int64_t>)];

    // Cache line 4: producer heartbeat
    alignas(CACHE_LINE) std::atomic<uint64_t> producer_heartbeat_ns;
    char _ph[CACHE_LINE - sizeof(std::atomic<uint64_t>)];

    // Cache line 5: backpressure drop counters
    alignas(CACHE_LINE) std::atomic<uint64_t> bp_drops_newest;
    std::atomic<uint64_t>                     bp_drops_oldest;
    char _pd[CACHE_LINE - 2 * sizeof(std::atomic<uint64_t>)];
};
static_assert(sizeof(RingBufferControl) == 6 * CACHE_LINE,
    "RingBufferControl cache-line layout changed");

// ─── RingBuffer ───────────────────────────────────────────────────────────────
class RingBuffer {
public:
    // ── Construction ─────────────────────────────────────────────────────────

    static constexpr size_t required_bytes(size_t capacity) noexcept {
        return sizeof(RingBufferControl) + capacity * sizeof(RingSlot);
    }

    // Create: initialise control block and slot sequences.
    // Call exactly once, in the process that creates the SHM segment.
    static RingBuffer create(void* shm, size_t capacity,
                              int64_t initial_credits = -1) noexcept {
        assert(is_pow2(capacity));
        auto* ctrl = new (shm) RingBufferControl{};
        ctrl->capacity    = capacity;
        ctrl->slot_stride = sizeof(RingSlot);
        ctrl->abi_version = RING_ABI_VERSION;
        ctrl->write_cursor.store(0, std::memory_order_relaxed);
        ctrl->read_cursor.store(0, std::memory_order_relaxed);
        ctrl->credits.store(initial_credits >= 0 ? initial_credits
                                                  : static_cast<int64_t>(capacity),
                            std::memory_order_relaxed);
        ctrl->producer_heartbeat_ns.store(0, std::memory_order_relaxed);
        ctrl->bp_drops_newest.store(0, std::memory_order_relaxed);
        ctrl->bp_drops_oldest.store(0, std::memory_order_relaxed);

        auto* slots = slots_base(shm);
        for (size_t i = 0; i < capacity; ++i) {
            new (&slots[i]) RingSlot{};
            slots[i].sequence.store(i, std::memory_order_relaxed);
        }
        std::atomic_thread_fence(std::memory_order_seq_cst);
        return RingBuffer{ctrl, slots};
    }

    // Attach: map an existing segment.
    // Throws std::runtime_error if ABI version mismatches.
    static RingBuffer attach(void* shm) {
        if (!shm) return RingBuffer{nullptr, nullptr};
        auto* ctrl = static_cast<RingBufferControl*>(shm);
        if (ctrl->abi_version != RING_ABI_VERSION) {
            throw std::runtime_error(
                "Ring buffer ABI version mismatch: expected "
                + std::to_string(RING_ABI_VERSION)
                + ", got " + std::to_string(ctrl->abi_version)
                + ". Rebuild all processes.");
        }
        return RingBuffer{ctrl, slots_base(shm)};
    }

    // ── Producer API ─────────────────────────────────────────────────────────

    // Non-blocking claim. Returns nullptr if ring is full or credits exhausted.
    // Caller MUST call commit_write() after filling the slot.
    RingSlot* try_claim() noexcept {
        if (ctrl_->credits.load(std::memory_order_acquire) <= 0) return nullptr;
        uint64_t pos  = ctrl_->write_cursor.load(std::memory_order_relaxed);
        RingSlot* slot = &slots_[pos & mask()];
        if (slot->sequence.load(std::memory_order_acquire) != pos) return nullptr;
        ctrl_->write_cursor.store(pos + 1, std::memory_order_relaxed);
        return slot;
    }

    // BLOCK: spin until a slot is free or timeout_ns elapses (then drop + log).
    RingSlot* try_claim_block(uint64_t timeout_ns) noexcept {
        const uint64_t deadline = now_ns() + timeout_ns;
        RingSlot* s;
        while ((s = try_claim()) == nullptr) {
            if (now_ns() >= deadline) {
                ctrl_->bp_drops_newest.fetch_add(1, std::memory_order_relaxed);
                LOG_WARN("Backpressure BLOCK timeout (%.0fms) – dropping message",
                         timeout_ns / 1e6);
                return nullptr;
            }
            spin_hint();
        }
        return s;
    }

    // DROP_OLDEST: evict the oldest unread slot, then claim the freed space.
    // The evicted slot's sequence is set to (read_pos + capacity), which the
    // consumer detects in try_peek() and uses to sync its local cursor forward.
    // WARNING: the consumer will silently skip the evicted message.
    RingSlot* try_claim_drop_oldest() noexcept {
        uint64_t pos  = ctrl_->write_cursor.load(std::memory_order_relaxed);
        RingSlot* slot = &slots_[pos & mask()];

        if (slot->sequence.load(std::memory_order_acquire) != pos) {
            // Ring full: evict oldest slot.
            uint64_t rpos = ctrl_->read_cursor.load(std::memory_order_acquire);
            // Mark as evicted: sequence = rpos + capacity.
            // Since ring is full, pos == rpos + capacity, so this equals pos,
            // which is exactly what try_claim() needs to see to proceed.
            slots_[rpos & mask()].sequence.store(
                rpos + ctrl_->capacity, std::memory_order_release);
            ctrl_->read_cursor.store(rpos + 1, std::memory_order_release);
            ctrl_->credits.fetch_add(1, std::memory_order_release);
            ctrl_->bp_drops_oldest.fetch_add(1, std::memory_order_relaxed);
            LOG_WARN("Backpressure DROP_OLDEST: evicted slot at read_pos=%lu",
                     (unsigned long)rpos);
            // Retry: slot should now be claimable.
            if (slot->sequence.load(std::memory_order_acquire) != pos)
                return nullptr;   // Should not happen in SPSC; be defensive.
        }
        if (ctrl_->credits.load(std::memory_order_acquire) <= 0) return nullptr;
        ctrl_->write_cursor.store(pos + 1, std::memory_order_relaxed);
        return slot;
    }

    // Publish a slot claimed by any try_claim* variant.
    // Reads position from slot->sequence (which still holds the claimed pos
    // before publish), avoiding the write_cursor-1 race for multi-slot writes.
    void commit_write(RingSlot* slot) noexcept {
        uint64_t pos = slot->sequence.load(std::memory_order_relaxed);  // == claimed pos
        ctrl_->credits.fetch_sub(1, std::memory_order_release);
        slot->sequence.store(pos + 1, std::memory_order_release);  // publish
        ctrl_->producer_heartbeat_ns.store(now_ns(), std::memory_order_relaxed);
    }

    // ── Multi-slot (fragmented) write ─────────────────────────────────────────
    // Splits `total_bytes` across consecutive slots when total_bytes > SLOT_DATA_SIZE.
    // First slot: type=original, flags=MSG_FRAG_FIRST, frag_count=N.
    // Middle slots: type=CONTINUATION, flags=MSG_FRAG_CONT.
    // Last slot:    type=CONTINUATION, flags=MSG_FRAG_LAST.
    // Single-slot message: flags=0, frag_count=1.
    //
    // Returns false (no slots written) if the ring lacks space for all N fragments.
    // Partial writes never occur.
    bool write_message(MsgType type, uint8_t shard_id, uint64_t ingress_ts,
                       const void* data, size_t total_bytes) noexcept {
        if (total_bytes == 0) return false;
        const uint8_t n = static_cast<uint8_t>(
            std::min((total_bytes + SLOT_DATA_SIZE - 1) / SLOT_DATA_SIZE,
                     size_t{255}));

        // Conservative pre-check (SPSC: no other producer can race us).
        if (fill_level() + n > ctrl_->capacity) return false;
        if (ctrl_->credits.load(std::memory_order_acquire) < static_cast<int64_t>(n))
            return false;

        // Claim all N slots before writing any.
        RingSlot* claimed[255];
        for (uint8_t i = 0; i < n; ++i) {
            claimed[i] = try_claim();
            if (!claimed[i]) return false;  // pre-check guarantees this won't happen
        }

        const uint8_t* src = static_cast<const uint8_t*>(data);
        size_t remaining = total_bytes;

        for (uint8_t i = 0; i < n; ++i) {
            size_t chunk = std::min(remaining, SLOT_DATA_SIZE);
            uint8_t flags = 0;
            if (n > 1) {
                if      (i == 0)     flags = MSG_FRAG_FIRST;
                else if (i < n - 1)  flags = MSG_FRAG_CONT;
                else                 flags = MSG_FRAG_LAST;
            }
            claimed[i]->header.type          = (i == 0) ? type : MsgType::CONTINUATION;
            claimed[i]->header.shard_id      = shard_id;
            claimed[i]->header.flags         = flags;
            claimed[i]->header.frag_count    = n;
            claimed[i]->header.payload_bytes = static_cast<uint32_t>(chunk);
            claimed[i]->header.ingress_ts_ns = ingress_ts;
            std::memcpy(claimed[i]->payload, src + i * SLOT_DATA_SIZE, chunk);
            remaining -= chunk;

            // Commit each slot individually; consumer may start reading
            // slot 0 while we write slot 1, which is fine (ordered SPSC).
            commit_write(claimed[i]);
        }
        return true;
    }

    // ── Consumer API ─────────────────────────────────────────────────────────

    // Returns pointer to the published slot at `read_pos`, or nullptr.
    // Takes read_pos by reference to handle DROP_OLDEST eviction:
    //   - seq == read_pos+1          → slot published; caller reads and commit_reads.
    //   - seq == read_pos+capacity   → slot was evicted; read_pos advanced, nullptr.
    //   - otherwise                  → not yet published; nullptr.
    const RingSlot* try_peek(uint64_t& read_pos) const noexcept {
        const RingSlot* slot = &slots_[read_pos & mask()];
        uint64_t seq = slot->sequence.load(std::memory_order_acquire);
        if (seq == read_pos + 1) return slot;
        // Eviction marker: producer advanced read_cursor on our behalf.
        if (seq == read_pos + ctrl_->capacity) {
            ++read_pos;  // sync past evicted slot
            return nullptr;
        }
        // Also sync if ctrl_->read_cursor is ahead (batched evictions).
        uint64_t rc = ctrl_->read_cursor.load(std::memory_order_acquire);
        if (rc > read_pos) { read_pos = rc; }
        return nullptr;
    }

    // Advance after consuming the slot at `read_pos`.
    void commit_read(uint64_t read_pos) noexcept {
        RingSlot* slot = &slots_[read_pos & mask()];
        slot->sequence.store(read_pos + ctrl_->capacity, std::memory_order_release);
        ctrl_->read_cursor.store(read_pos + 1, std::memory_order_release);
        ctrl_->credits.fetch_add(1, std::memory_order_release);
    }

    // Batch-grant additional credits to the producer.
    void grant_credits(int64_t n) noexcept {
        ctrl_->credits.fetch_add(n, std::memory_order_release);
    }

    // ── Monitoring ───────────────────────────────────────────────────────────
    uint64_t write_cursor()         const noexcept { return ctrl_->write_cursor.load(std::memory_order_acquire); }
    uint64_t read_cursor_snapshot() const noexcept { return ctrl_->read_cursor.load(std::memory_order_acquire); }
    int64_t  credits_snapshot()     const noexcept { return ctrl_->credits.load(std::memory_order_acquire); }
    uint64_t producer_heartbeat_ns()const noexcept { return ctrl_->producer_heartbeat_ns.load(std::memory_order_acquire); }
    uint64_t bp_drops_newest()      const noexcept { return ctrl_->bp_drops_newest.load(std::memory_order_relaxed); }
    uint64_t bp_drops_oldest()      const noexcept { return ctrl_->bp_drops_oldest.load(std::memory_order_relaxed); }
    uint64_t fill_level()           const noexcept { return write_cursor() - read_cursor_snapshot(); }
    size_t   capacity()             const noexcept { return ctrl_ ? ctrl_->capacity : 0; }

private:
    RingBuffer(RingBufferControl* ctrl, RingSlot* slots) noexcept
        : ctrl_(ctrl), slots_(slots) {}

    uint64_t mask() const noexcept { return ctrl_->capacity - 1; }

    static RingSlot* slots_base(void* shm) noexcept {
        return reinterpret_cast<RingSlot*>(
            static_cast<uint8_t*>(shm) + sizeof(RingBufferControl));
    }

    RingBufferControl* ctrl_{nullptr};
    RingSlot*          slots_{nullptr};
};

} // namespace mktdata
