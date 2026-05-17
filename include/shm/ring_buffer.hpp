#pragma once
// ─── Lock-free SPSC ring buffer in POSIX shared memory ───────────────────────
//
// Layout of a single SHM segment:
//
//   [ RingBufferControl (5 × 64-byte cache lines) ]
//   [ RingSlot[0] ][ RingSlot[1] ] ... [ RingSlot[N-1] ]
//
// Visibility protocol (LMAX Disruptor-inspired):
//
//   Initial state: slot[i].sequence = i
//
//   Producer claims slot at position P:
//     1. Load slot[P & mask].sequence (acquire).
//        If != P  →  ring is full, try again later.
//     2. Atomically advance write_cursor P → P+1 (relaxed; single producer).
//     3. Write payload into slot.
//     4. Store slot.sequence = P+1  (release)  ← makes data visible.
//
//   Consumer reads slot at position C:
//     1. Load slot[C & mask].sequence (acquire).
//        If != C+1  →  nothing yet, spin/yield.
//     2. Read payload.
//     3. Store slot.sequence = C + capacity  (release)  ← recycles for producer.
//     4. Advance consumer local cursor C++; update control.read_cursor.
//
//   Credit-based flow control:
//     - credits is initialized by the caller (e.g. 8192).
//     - Producer decrements before writing; blocks if credits ≤ 0.
//     - Consumer increments after processing; this is the "grant credits" path.
//     - This gives the consumer independent rate control beyond the ring size.

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <cassert>
#include <new>
#include "common/types.hpp"
#include "common/utils.hpp"

namespace mktdata {

// ─── Control block (lives at offset 0 of the SHM segment) ────────────────────
struct alignas(CACHE_LINE) RingBufferControl {
    // Static metadata (written once at creation, read-only thereafter)
    uint64_t capacity;        // number of slots; must be a power of 2
    uint64_t slot_stride;     // sizeof(RingSlot) – kept here for runtime checks

    // Producer cursor – written by producer, read by consumer to detect lag
    alignas(CACHE_LINE) std::atomic<uint64_t> write_cursor;
    char _pw[CACHE_LINE - sizeof(std::atomic<uint64_t>)];

    // Consumer cursor – written by consumer, read by producer for back-pressure
    alignas(CACHE_LINE) std::atomic<uint64_t> read_cursor;
    char _pr[CACHE_LINE - sizeof(std::atomic<uint64_t>)];

    // Application-level flow-control credits.
    // Consumer grants credits; producer withdraws them.
    alignas(CACHE_LINE) std::atomic<int64_t> credits;
    char _pc[CACHE_LINE - sizeof(std::atomic<int64_t>)];

    // Heartbeat from producer (updated every batch); lets consumer detect stalls.
    alignas(CACHE_LINE) std::atomic<uint64_t> producer_heartbeat_ns;
    char _ph[CACHE_LINE - sizeof(std::atomic<uint64_t>)];
};
static_assert(sizeof(RingBufferControl) == 5 * CACHE_LINE);

// ─── RingBuffer class ─────────────────────────────────────────────────────────
// A non-owning view over a mapped SHM segment.
// Does NOT manage the SHM lifetime; use ShmManager for that.
class RingBuffer {
public:
    // ── Construction helpers ─────────────────────────────────────────────────

    // Total SHM bytes needed for a ring with the given capacity.
    static constexpr size_t required_bytes(size_t capacity) noexcept {
        return sizeof(RingBufferControl) + capacity * sizeof(RingSlot);
    }

    // Create: zero-initialize and set up the control block + slot sequences.
    // Call this exactly once, in the process that creates the SHM segment.
    static RingBuffer create(void* shm, size_t capacity,
                              int64_t initial_credits = -1) noexcept {
        assert(is_pow2(capacity));
        auto* ctrl = new (shm) RingBufferControl{};
        ctrl->capacity   = capacity;
        ctrl->slot_stride = sizeof(RingSlot);
        ctrl->write_cursor.store(0, std::memory_order_relaxed);
        ctrl->read_cursor.store(0, std::memory_order_relaxed);
        ctrl->credits.store(initial_credits >= 0 ? initial_credits
                                                  : static_cast<int64_t>(capacity),
                            std::memory_order_relaxed);
        ctrl->producer_heartbeat_ns.store(0, std::memory_order_relaxed);

        auto* slots = reinterpret_cast<RingSlot*>(
            static_cast<uint8_t*>(shm) + sizeof(RingBufferControl));
        for (size_t i = 0; i < capacity; ++i) {
            new (&slots[i]) RingSlot{};
            slots[i].sequence.store(i, std::memory_order_relaxed);
        }
        std::atomic_thread_fence(std::memory_order_seq_cst);
        return RingBuffer{ctrl, slots};
    }

    // Attach: open an existing segment (no initialization).
    static RingBuffer attach(void* shm) noexcept {
        auto* ctrl  = static_cast<RingBufferControl*>(shm);
        auto* slots = reinterpret_cast<RingSlot*>(
            static_cast<uint8_t*>(shm) + sizeof(RingBufferControl));
        return RingBuffer{ctrl, slots};
    }

    // ── Producer API ─────────────────────────────────────────────────────────

    // Returns pointer to RingSlot payload area if a slot is available and
    // there are enough credits; otherwise nullptr (non-blocking).
    // Caller MUST call commit_write() after filling the payload.
    RingSlot* try_claim() noexcept {
        if (ctrl_->credits.load(std::memory_order_acquire) <= 0)
            return nullptr;

        uint64_t pos  = ctrl_->write_cursor.load(std::memory_order_relaxed);
        uint64_t mask = ctrl_->capacity - 1;
        RingSlot* slot = &slots_[pos & mask];

        // Slot is "empty / available to the producer" when sequence == pos
        if (slot->sequence.load(std::memory_order_acquire) != pos)
            return nullptr;   // ring full

        ctrl_->write_cursor.store(pos + 1, std::memory_order_relaxed);
        // Store the current write position into the header for tracking
        slot->header.ingress_ts_ns = 0;   // will be overwritten by caller
        return slot;
    }

    // Publish the slot claimed by try_claim().
    // pos is the write cursor value at the time of claim (write_cursor - 1 after claim).
    void commit_write(RingSlot* slot) noexcept {
        uint64_t pos = ctrl_->write_cursor.load(std::memory_order_relaxed) - 1;
        ctrl_->credits.fetch_sub(1, std::memory_order_release);
        // Setting sequence to pos+1 makes the slot visible to the consumer.
        slot->sequence.store(pos + 1, std::memory_order_release);
        // Update heartbeat
        ctrl_->producer_heartbeat_ns.store(now_ns(), std::memory_order_relaxed);
    }

    // Spin until a slot is available (for non-critical back-pressure path).
    RingSlot* claim_blocking() noexcept {
        RingSlot* s;
        while ((s = try_claim()) == nullptr) spin_hint();
        return s;
    }

    // ── Consumer API ─────────────────────────────────────────────────────────

    // Returns pointer to the next slot if published; nullptr if empty.
    // read_pos is the consumer's local read cursor (caller-maintained).
    const RingSlot* try_peek(uint64_t read_pos) const noexcept {
        const RingSlot* slot = &slots_[read_pos & (ctrl_->capacity - 1)];
        // Published when sequence == read_pos + 1
        if (slot->sequence.load(std::memory_order_acquire) != read_pos + 1)
            return nullptr;
        return slot;
    }

    // Advance after consuming slot at read_pos.
    void commit_read(uint64_t read_pos) noexcept {
        RingSlot* slot = &slots_[read_pos & (ctrl_->capacity - 1)];
        // Recycle: sequence = read_pos + capacity  (makes slot writable again)
        slot->sequence.store(read_pos + ctrl_->capacity, std::memory_order_release);
        ctrl_->read_cursor.store(read_pos + 1, std::memory_order_release);
        // Grant one credit back to the producer.
        ctrl_->credits.fetch_add(1, std::memory_order_release);
    }

    // Grant additional credits to the producer (batch refill).
    void grant_credits(int64_t n) noexcept {
        ctrl_->credits.fetch_add(n, std::memory_order_release);
    }

    // ── Monitoring ───────────────────────────────────────────────────────────
    uint64_t write_cursor() const noexcept {
        return ctrl_->write_cursor.load(std::memory_order_acquire);
    }
    uint64_t read_cursor_snapshot() const noexcept {
        return ctrl_->read_cursor.load(std::memory_order_acquire);
    }
    int64_t credits_snapshot() const noexcept {
        return ctrl_->credits.load(std::memory_order_acquire);
    }
    uint64_t producer_heartbeat_ns() const noexcept {
        return ctrl_->producer_heartbeat_ns.load(std::memory_order_acquire);
    }
    uint64_t fill_level() const noexcept {
        uint64_t w = write_cursor();
        uint64_t r = read_cursor_snapshot();
        return w - r;
    }
    size_t capacity() const noexcept { return ctrl_->capacity; }

private:
    RingBuffer(RingBufferControl* ctrl, RingSlot* slots) noexcept
        : ctrl_(ctrl), slots_(slots) {}

    RingBufferControl* ctrl_{nullptr};
    RingSlot*          slots_{nullptr};
};

} // namespace mktdata
