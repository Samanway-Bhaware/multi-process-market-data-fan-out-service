// ─── Unit tests: consistent hash ─────────────────────────────────────────────
#include <gtest/gtest.h>
#include <unordered_map>
#include <cmath>
#include "hash/consistent_hash.hpp"

using namespace mktdata;

// ── Test: HRW is deterministic ────────────────────────────────────────────────
TEST(ConsistentHash, HRWDeterministic) {
    const uint32_t N = 8;
    Symbol sym("BTCUSDT");
    uint32_t s1 = hrw_shard(sym, N);
    uint32_t s2 = hrw_shard(sym, N);
    EXPECT_EQ(s1, s2);
    EXPECT_LT(s1, N);
}

// ── Test: HRW distributes uniformly ──────────────────────────────────────────
TEST(ConsistentHash, HRWDistribution) {
    const uint32_t N = 8;
    std::unordered_map<uint32_t, int> counts;
    // 800 synthetic symbols
    for (int i = 0; i < 800; ++i) {
        char buf[16]{};
        snprintf(buf, sizeof(buf), "SYM%04d", i);
        uint32_t s = hrw_shard(std::string_view(buf), N);
        ASSERT_LT(s, N);
        counts[s]++;
    }
    // Each shard should get roughly 100 ± 40 symbols (chi-squared tolerance)
    for (uint32_t s = 0; s < N; ++s) {
        int c = counts[s];
        EXPECT_GE(c, 50) << "Shard " << s << " has too few symbols";
        EXPECT_LE(c, 200) << "Shard " << s << " has too many symbols";
    }
}

// ── Test: HRW minimal disruption on shard removal ────────────────────────────
TEST(ConsistentHash, HRWMinimalDisruption) {
    const uint32_t N_before = 8;
    const uint32_t N_after  = 7;  // simulate removing shard 7
    int moved = 0, total = 1000;
    for (int i = 0; i < total; ++i) {
        char buf[16]{};
        snprintf(buf, sizeof(buf), "SYM%05d", i);
        uint32_t sb = hrw_shard(std::string_view(buf), N_before);
        uint32_t sa = hrw_shard(std::string_view(buf), N_after);
        if (sb != sa) ++moved;
    }
    // Expect roughly 1/8 of symbols to move
    double expected_move_rate = 1.0 / N_before;
    double actual_move_rate   = static_cast<double>(moved) / total;
    EXPECT_NEAR(actual_move_rate, expected_move_rate, 0.05)
        << "Too many symbols moved on shard removal";
}

// ── Test: virtual-node ring lookup ────────────────────────────────────────────
TEST(ConsistentHash, VNodeRingLookup) {
    ConsistentHashRing ring;
    ring.build(8);
    EXPECT_FALSE(ring.empty());

    uint32_t s = ring.lookup("BTCUSDT");
    EXPECT_LT(s, 8u);
    // Deterministic
    EXPECT_EQ(s, ring.lookup("BTCUSDT"));
}

// ── Test: ring handles shard removal ─────────────────────────────────────────
TEST(ConsistentHash, VNodeRingRemoveShard) {
    ConsistentHashRing ring;
    ring.build(4);
    uint32_t shard = ring.lookup("ETHUSDT");

    ring.remove_shard(shard);
    // After removal, symbol should still resolve (to a different shard)
    uint32_t new_shard = ring.lookup("ETHUSDT");
    EXPECT_NE(new_shard, shard);
    EXPECT_LT(new_shard, 4u);
}
