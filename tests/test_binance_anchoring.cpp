// ─── Binance anchoring-rule unit tests ───────────────────────────────────────
//
// Replays the canonical sequence from the Binance diff-depth documentation and
// verifies every step of the anchoring rule:
//
//   After a REST snapshot with lastUpdateId = S:
//     Step 1. Discard all buffered events where  u <= S.
//     Step 2. First kept event must satisfy U <= S+1 AND u >= S+1.
//             (u >= S+1 is guaranteed by step 1; U <= S+1 is checked explicitly.)
//     Step 3. Apply kept events in order; expected_next = S+1.
//     Step 4. Each subsequent event must have U == expected_next.
//
// Test cases:
//   1. Nominal path  – events [91,100][101,105][106,110]; snapshot S=100.
//   2. Pre-snapshot events discarded correctly.
//   3. Anchoring failure – snapshot arrives too late (U > S+1); re-request.
//   4. Gap detection in SYNCED state; transition to BUFFERING.
//   5. Stale event (u < expected_next) silently discarded, no gap triggered.
//   6. MAX_BUFFER overflow: oldest buffered entry evicted, not unbounded.

#include <gtest/gtest.h>
#include "shard/sequence_tracker.hpp"
#include "common/types.hpp"

using namespace mktdata;

// ─── Helper: build an L2Diff with just the sequence fields set ───────────────
static L2Diff make_diff(uint64_t U, uint64_t u, const char* sym = "BTCUSDT") {
    L2Diff d{};
    d.symbol           = Symbol(sym);
    d.first_update_id  = U;
    d.last_update_id   = u;
    d.ingress_ts_ns    = 1'000'000'000ULL;  // arbitrary non-zero
    d.num_bids = d.num_asks = 0;
    return d;
}

// Helper: build a Snapshot with lastUpdateId = S
static Snapshot make_snap(uint64_t S, const char* sym = "BTCUSDT") {
    Snapshot s{};
    s.symbol           = Symbol(sym);
    s.last_update_id   = S;
    s.ingress_ts_ns    = 2'000'000'000ULL;
    s.num_bids = s.num_asks = 0;
    return s;
}

// ─── 1. Nominal path ─────────────────────────────────────────────────────────
// Events arrive, snapshot S=100 comes in, anchoring succeeds, SYNCED.
TEST(BinanceAnchoring, NominalPath) {
    int snap_requests = 0;
    SymbolSequenceTracker tracker(
        Symbol("BTCUSDT"),
        [&](const Symbol&) { ++snap_requests; });

    // Constructor calls enter_buffering() → one snapshot request
    EXPECT_EQ(snap_requests, 1);
    EXPECT_EQ(tracker.state(), SyncState::BUFFERING);

    // Buffer three events before snapshot arrives
    std::vector<uint64_t> applied;
    auto apply = [&](const L2Diff& d) { applied.push_back(d.last_update_id); };

    tracker.on_diff(make_diff(91,  100), apply);
    tracker.on_diff(make_diff(101, 105), apply);
    tracker.on_diff(make_diff(106, 110), apply);
    EXPECT_EQ(tracker.buffer_size(), 3u);
    EXPECT_TRUE(applied.empty());  // nothing dispatched yet

    // Snapshot arrives with S=100
    Snapshot snap = make_snap(100);
    tracker.on_snapshot(snap, apply);

    // Step 1: event [91,100] discarded (u=100 <= S=100)
    // Step 2: first kept event is [101,105]: U=101 <= S+1=101, u=105 >= 101 ✓
    // Step 3: apply [101,105] then [106,110] in order
    ASSERT_EQ(applied.size(), 2u);
    EXPECT_EQ(applied[0], 105u);
    EXPECT_EQ(applied[1], 110u);

    EXPECT_EQ(tracker.state(), SyncState::SYNCED);
    EXPECT_EQ(tracker.expected_next(), 111u);

    // Step 4: next event must have U == 111
    tracker.on_diff(make_diff(111, 115), apply);
    ASSERT_EQ(applied.size(), 3u);
    EXPECT_EQ(applied[2], 115u);
    EXPECT_EQ(tracker.expected_next(), 116u);
}

// ─── 2. All buffered events discarded (all u <= S) ────────────────────────────
TEST(BinanceAnchoring, AllEventsDiscarded) {
    int snap_requests = 0;
    SymbolSequenceTracker tracker(Symbol("BTCUSDT"),
        [&](const Symbol&) { ++snap_requests; });

    std::vector<uint64_t> applied;
    auto apply = [&](const L2Diff& d) { applied.push_back(d.last_update_id); };

    // Buffer events all older than the snapshot
    tracker.on_diff(make_diff(50, 60), apply);
    tracker.on_diff(make_diff(61, 70), apply);

    // Snapshot arrives at S=100 – all buffered events have u <= 100
    tracker.on_snapshot(make_snap(100), apply);
    EXPECT_TRUE(applied.empty());  // nothing to apply
    EXPECT_EQ(tracker.state(), SyncState::SYNCED);
    EXPECT_EQ(tracker.expected_next(), 101u);
}

// ─── 3. Anchoring failure: U > S+1, snapshot must be re-requested ────────────
TEST(BinanceAnchoring, AnchoringFailure) {
    int snap_requests = 0;
    SymbolSequenceTracker tracker(Symbol("BTCUSDT"),
        [&](const Symbol&) { ++snap_requests; });

    std::vector<uint64_t> applied;
    auto apply = [&](const L2Diff& d) { applied.push_back(d.last_update_id); };

    // Only one buffered event; its U=105 > S+1=101 → gap between snapshot and stream
    tracker.on_diff(make_diff(105, 110), apply);

    snap_requests = 0;  // reset to track re-request
    tracker.on_snapshot(make_snap(99), apply);  // S=99, anchor needs U<=100

    // U=105 > 100: anchoring fails, re-enter BUFFERING
    EXPECT_EQ(tracker.state(), SyncState::BUFFERING);
    EXPECT_EQ(snap_requests, 1);  // re-request issued
    EXPECT_TRUE(applied.empty());
}

// ─── 4. Gap detection in SYNCED state ────────────────────────────────────────
TEST(BinanceAnchoring, GapDetectedInSynced) {
    int snap_requests = 0;
    SymbolSequenceTracker tracker(Symbol("BTCUSDT"),
        [&](const Symbol&) { ++snap_requests; });

    std::vector<uint64_t> applied;
    auto apply = [&](const L2Diff& d) { applied.push_back(d.last_update_id); };

    // Get to SYNCED
    tracker.on_snapshot(make_snap(100), apply);
    EXPECT_EQ(tracker.state(), SyncState::SYNCED);
    EXPECT_EQ(tracker.expected_next(), 101u);

    // Normal update
    tracker.on_diff(make_diff(101, 105), apply);
    EXPECT_EQ(tracker.expected_next(), 106u);

    snap_requests = 0;
    // Gap: U=110 != expected 106
    tracker.on_diff(make_diff(110, 115), apply);

    EXPECT_EQ(tracker.state(), SyncState::BUFFERING);
    EXPECT_EQ(tracker.gap_count(), 1u);
    EXPECT_EQ(snap_requests, 1);  // snapshot re-requested

    // The gapped event is buffered; apply it once snapshot arrives
    tracker.on_snapshot(make_snap(109), apply);
    // S=109, anchor: U=110 <= S+1=110 ✓
    EXPECT_EQ(tracker.state(), SyncState::SYNCED);
    ASSERT_FALSE(applied.empty());
    EXPECT_EQ(applied.back(), 115u);
}

// ─── 5. Stale event silently discarded (u < expected_next) ───────────────────
TEST(BinanceAnchoring, StaleEventDiscarded) {
    int snap_requests = 0;
    SymbolSequenceTracker tracker(Symbol("BTCUSDT"),
        [&](const Symbol&) { ++snap_requests; });

    std::vector<uint64_t> applied;
    auto apply = [&](const L2Diff& d) { applied.push_back(d.last_update_id); };

    tracker.on_snapshot(make_snap(100), apply);
    EXPECT_EQ(tracker.state(), SyncState::SYNCED);

    tracker.on_diff(make_diff(101, 105), apply);  // applied: expected_next=106
    size_t count_before = applied.size();

    // Stale: u=104 < expected_next=106 → silently discard, no gap
    tracker.on_diff(make_diff(103, 104), apply);
    EXPECT_EQ(tracker.state(), SyncState::SYNCED);  // still synced
    EXPECT_EQ(applied.size(), count_before);         // nothing new applied
    EXPECT_EQ(tracker.gap_count(), 0u);
    EXPECT_EQ(snap_requests, 1);  // no re-request
}

// ─── 6. MAX_BUFFER overflow evicts oldest entry ───────────────────────────────
TEST(BinanceAnchoring, MaxBufferEvictsOldest) {
    SymbolSequenceTracker tracker(Symbol("BTCUSDT"), [](const Symbol&){});

    std::vector<uint64_t> applied;
    auto apply = [&](const L2Diff& d) { applied.push_back(d.last_update_id); };

    // Fill buffer past MAX_BUFFER (1024 entries)
    // First entry: U=1, u=1
    // We'll check that after 1025 pushes the buffer is still at most 1024
    for (uint64_t i = 1; i <= 1025; ++i) {
        tracker.on_diff(make_diff(i, i), apply);
    }
    EXPECT_LE(tracker.buffer_size(), 1024u);

    // Snapshot anchors at the last entry in the (now evicted) buffer window.
    // After eviction, oldest entry is at U=2 (entry at index 0 was evicted).
    // Snapshot S=1 → anchor U<=2; entry U=2 >= 2, so anchoring should succeed.
    tracker.on_snapshot(make_snap(1), apply);
    EXPECT_EQ(tracker.state(), SyncState::SYNCED);
}
