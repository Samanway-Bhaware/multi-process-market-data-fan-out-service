// ─── Unit tests: sequence tracker (gap detection + recovery) ─────────────────
#include <gtest/gtest.h>
#include <vector>
#include "shard/sequence_tracker.hpp"
#include "common/types.hpp"

using namespace mktdata;

// ── Helpers ───────────────────────────────────────────────────────────────────
static L2Diff make_diff(uint64_t U, uint64_t u, std::string_view sym = "BTCUSDT") {
    L2Diff d{};
    d.symbol           = Symbol(sym);
    d.first_update_id  = U;
    d.last_update_id   = u;
    return d;
}

static Snapshot make_snap(uint64_t last_id, std::string_view sym = "BTCUSDT") {
    Snapshot s{};
    s.symbol          = Symbol(sym);
    s.last_update_id  = last_id;
    return s;
}

// ── Test: initial buffering until snapshot ───────────────────────────────────
TEST(SequenceTracker, InitialBuffering) {
    bool snapshot_requested = false;
    SymbolSequenceTracker tracker(
        Symbol("BTCUSDT"),
        [&](const Symbol&){ snapshot_requested = true; }
    );
    EXPECT_EQ(tracker.state(), SyncState::BUFFERING);
    EXPECT_TRUE(snapshot_requested);

    // Events before snapshot should be buffered
    std::vector<L2Diff> applied;
    bool r = tracker.on_diff(make_diff(1, 5), [&](const L2Diff& d){ applied.push_back(d); });
    EXPECT_FALSE(r);
    EXPECT_EQ(applied.size(), 0u);
    EXPECT_EQ(tracker.buffer_size(), 1u);
}

// ── Test: snapshot anchors sequence and applies buffer ───────────────────────
TEST(SequenceTracker, SnapshotAnchorsAndAppliesBuffer) {
    bool snap_req = false;
    SymbolSequenceTracker tracker(
        Symbol("BTCUSDT"),
        [&](const Symbol&){ snap_req = true; }
    );

    // Buffer some events
    std::vector<L2Diff> applied;
    auto apply = [&](const L2Diff& d){ applied.push_back(d); };

    tracker.on_diff(make_diff(1, 5),   apply);   // pre-snapshot, will be discarded
    tracker.on_diff(make_diff(6, 10),  apply);   // U=6 > S+1=6: borderline
    tracker.on_diff(make_diff(11, 15), apply);

    EXPECT_EQ(applied.size(), 0u);

    // Snapshot at S=5 → S+1=6
    tracker.on_snapshot(make_snap(5), apply);

    EXPECT_EQ(tracker.state(), SyncState::SYNCED);
    // Both events after snapshot should have been applied
    EXPECT_EQ(applied.size(), 2u);
    EXPECT_EQ(applied[0].first_update_id, 6u);
    EXPECT_EQ(applied[1].first_update_id, 11u);
    EXPECT_EQ(tracker.expected_next(), 16u);
}

// ── Test: normal sequential delivery ─────────────────────────────────────────
TEST(SequenceTracker, NormalDelivery) {
    SymbolSequenceTracker tracker(
        Symbol("ETHUSDT"),
        [](const Symbol&){}   // no-op snapshot requester
    );

    // Anchor via snapshot
    std::vector<L2Diff> applied;
    auto apply = [&](const L2Diff& d){ applied.push_back(d); };
    tracker.on_snapshot(make_snap(100, "ETHUSDT"), apply);
    EXPECT_EQ(tracker.state(), SyncState::SYNCED);

    // Send sequential events
    tracker.on_diff(make_diff(101, 105, "ETHUSDT"), apply);
    tracker.on_diff(make_diff(106, 110, "ETHUSDT"), apply);
    tracker.on_diff(make_diff(111, 115, "ETHUSDT"), apply);

    EXPECT_EQ(applied.size(), 3u);
    EXPECT_EQ(tracker.expected_next(), 116u);
    EXPECT_EQ(tracker.gap_count(), 0u);
}

// ── Test: gap detection triggers snapshot re-request ─────────────────────────
TEST(SequenceTracker, GapDetection) {
    int snap_requests = 0;
    SymbolSequenceTracker tracker(
        Symbol("BTCUSDT"),
        [&](const Symbol&){ ++snap_requests; }
    );

    std::vector<L2Diff> applied;
    auto apply = [&](const L2Diff& d){ applied.push_back(d); };

    tracker.on_snapshot(make_snap(100), apply);
    EXPECT_EQ(snap_requests, 1);
    EXPECT_EQ(tracker.state(), SyncState::SYNCED);

    // Normal event
    tracker.on_diff(make_diff(101, 105), apply);
    EXPECT_EQ(applied.size(), 1u);

    // GAP: jump from u=105 to U=200 (expected 106)
    tracker.on_diff(make_diff(200, 210), apply);
    EXPECT_EQ(tracker.state(), SyncState::BUFFERING);
    EXPECT_EQ(tracker.gap_count(), 1u);
    EXPECT_EQ(snap_requests, 2);  // new snapshot requested

    // Recovery: snapshot at S=210
    tracker.on_snapshot(make_snap(210), apply);
    EXPECT_EQ(tracker.state(), SyncState::SYNCED);
}

// ── Test: stale events (u < expected_next) are silently discarded ─────────────
TEST(SequenceTracker, StaleEventsDiscarded) {
    SymbolSequenceTracker tracker(
        Symbol("BTCUSDT"),
        [](const Symbol&){}
    );
    std::vector<L2Diff> applied;
    auto apply = [&](const L2Diff& d){ applied.push_back(d); };

    tracker.on_snapshot(make_snap(100), apply);
    tracker.on_diff(make_diff(101, 105), apply);
    // Duplicate / stale
    tracker.on_diff(make_diff(101, 105), apply);
    tracker.on_diff(make_diff(50, 80),   apply);  // very stale

    EXPECT_EQ(applied.size(), 1u);    // only first one applied
    EXPECT_EQ(tracker.gap_count(), 0u);
}
