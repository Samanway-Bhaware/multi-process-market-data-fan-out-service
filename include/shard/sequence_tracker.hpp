#pragma once
// ─── Per-symbol sequence-number gap detector ─────────────────────────────────
//
// Binance diff-depth stream events carry [U, u] = [first_update_id, last_update_id].
// Invariant: consecutive events must satisfy  U_next == u_prev + 1.
//
// State machine per symbol:
//
//   INIT         – waiting for the first snapshot to anchor sequence numbers.
//   BUFFERING    – snapshot is in flight; buffer incoming diffs.
//   SYNCED       – normal operation; verify U == expected.
//   GAP_DETECTED – gap seen; request new snapshot (transition to BUFFERING).
//
// Recovery procedure (mirrors Binance documentation):
//   1. On gap or initial start: enter BUFFERING, request REST snapshot.
//   2. Snapshot arrives with lastUpdateId = S.
//   3. Discard buffered events where u <= S.
//   4. Verify first kept event satisfies U <= S+1 <= u.
//   5. Apply buffered events in order; transition to SYNCED.

#include <cstdint>
#include <vector>
#include <string>
#include <functional>
#include "common/types.hpp"
#include "common/utils.hpp"

namespace mktdata {

enum class SyncState : uint8_t {
    INIT,
    BUFFERING,
    SYNCED,
    GAP_DETECTED,
};

// ─── Buffered diff waiting for snapshot ──────────────────────────────────────
struct BufferedDiff {
    uint64_t first_update_id;
    uint64_t last_update_id;
    L2Diff   diff;
};

// ─── Callback type for requesting a snapshot ─────────────────────────────────
// Called by the tracker when a snapshot is needed (gap detected, or initial start).
using SnapshotRequestFn = std::function<void(const Symbol&)>;

// ─── SymbolSequenceTracker ────────────────────────────────────────────────────
class SymbolSequenceTracker {
public:
    explicit SymbolSequenceTracker(Symbol sym,
                                    SnapshotRequestFn request_snapshot)
        : symbol_(sym)
        , request_snapshot_(std::move(request_snapshot))
    {
        enter_buffering();  // Always start by fetching a snapshot
    }

    // ── Main entry point: called for each incoming L2Diff ────────────────────
    // Returns true if the diff should be applied to the order book.
    // Returns false if the diff was buffered (snapshot pending) or discarded.
    // Pass apply_fn to process ready diffs in order.
    using ApplyFn = std::function<void(const L2Diff&)>;
    bool on_diff(const L2Diff& diff, ApplyFn apply_fn) {
        switch (state_) {
        case SyncState::SYNCED:
            return handle_synced(diff, apply_fn);

        case SyncState::BUFFERING:
            buffer_.push_back({diff.first_update_id, diff.last_update_id, diff});
            if (buffer_.size() > MAX_BUFFER)
                buffer_.erase(buffer_.begin());   // prevent unbounded growth
            return false;

        case SyncState::GAP_DETECTED:
            // Re-entered buffering; discard until snapshot arrives
            buffer_.push_back({diff.first_update_id, diff.last_update_id, diff});
            return false;

        case SyncState::INIT:
            enter_buffering();
            return false;
        }
        return false;
    }

    // ── Called when a REST snapshot arrives ──────────────────────────────────
    // apply_fn will be called for each buffered diff that should be applied.
    void on_snapshot(const Snapshot& snap, ApplyFn apply_fn) {
        if (state_ != SyncState::BUFFERING && state_ != SyncState::GAP_DETECTED) {
            LOG_WARN("Unexpected snapshot for %.*s in state %d",
                     (int)SYMBOL_LEN, symbol_.data, (int)state_);
            return;
        }

        uint64_t S = snap.last_update_id;
        expected_next_ = S + 1;

        // Discard buffered events with u <= S
        auto it = buffer_.begin();
        while (it != buffer_.end() && it->last_update_id <= S) ++it;

        // Validate first kept event
        if (it != buffer_.end()) {
            if (it->first_update_id > S + 1) {
                LOG_WARN("[%.*s] Gap after snapshot: expected U<=%lu got U=%lu; re-requesting",
                         (int)SYMBOL_LEN, symbol_.data,
                         (unsigned long)(S+1), (unsigned long)it->first_update_id);
                buffer_.erase(buffer_.begin(), it);
                enter_buffering();
                return;
            }
        }

        // Apply remaining buffered diffs in order
        for (auto jt = it; jt != buffer_.end(); ++jt) {
            if (jt->first_update_id != expected_next_ &&
                jt->first_update_id > expected_next_) {
                LOG_WARN("[%.*s] Gap in buffered stream U=%lu expected=%lu",
                         (int)SYMBOL_LEN, symbol_.data,
                         (unsigned long)jt->first_update_id,
                         (unsigned long)expected_next_);
                // Re-buffer from here
                buffer_.erase(buffer_.begin(), jt);
                enter_buffering();
                return;
            }
            apply_fn(jt->diff);
            expected_next_ = jt->last_update_id + 1;
        }

        buffer_.clear();
        state_ = SyncState::SYNCED;
        gap_count_ = 0;

        LOG_INFO("[%.*s] Synced at lastUpdateId=%lu",
                 (int)SYMBOL_LEN, symbol_.data, (unsigned long)S);
    }

    // ── Accessors ────────────────────────────────────────────────────────────
    SyncState   state()            const noexcept { return state_; }
    uint64_t    expected_next()    const noexcept { return expected_next_; }
    uint64_t    last_applied()     const noexcept { return expected_next_ - 1; }
    uint64_t    gap_count()        const noexcept { return gap_count_; }
    size_t      buffer_size()      const noexcept { return buffer_.size(); }
    const Symbol& symbol()         const noexcept { return symbol_; }

    bool is_synced() const noexcept { return state_ == SyncState::SYNCED; }

private:
    static constexpr size_t MAX_BUFFER = 1024;  // max buffered diffs during snapshot

    bool handle_synced(const L2Diff& diff, ApplyFn apply_fn) {
        // Validate continuity
        if (diff.first_update_id != expected_next_) {
            if (diff.last_update_id < expected_next_) {
                // Stale event, safe to discard
                return false;
            }
            // True gap
            ++gap_count_;
            LOG_WARN("[%.*s] Gap detected: expected U=%lu got U=%lu (gap #%lu)",
                     (int)SYMBOL_LEN, symbol_.data,
                     (unsigned long)expected_next_,
                     (unsigned long)diff.first_update_id,
                     (unsigned long)gap_count_);
            state_ = SyncState::GAP_DETECTED;
            buffer_.push_back({diff.first_update_id, diff.last_update_id, diff});
            enter_buffering();
            return false;
        }

        apply_fn(diff);
        expected_next_ = diff.last_update_id + 1;
        return true;
    }

    void enter_buffering() {
        state_ = SyncState::BUFFERING;
        buffer_.clear();
        request_snapshot_(symbol_);
    }

    Symbol             symbol_;
    SyncState          state_         = SyncState::INIT;
    uint64_t           expected_next_ = 0;
    uint64_t           gap_count_     = 0;
    std::vector<BufferedDiff> buffer_;
    SnapshotRequestFn  request_snapshot_;
};

} // namespace mktdata
