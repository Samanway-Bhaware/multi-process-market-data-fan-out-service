#pragma once
// ─── Consistent hashing ring for symbol-to-shard assignment ─────────────────
//
// Uses Rendezvous (HRW) hashing: for each (symbol, shard) pair we compute a
// score; the shard with the highest score wins. This requires no ring data
// structure, handles shard count changes gracefully, and produces uniformly
// distributed loads.
//
// For a fixed shard count the hot path is simply:
//   shard = argmax_i score(symbol, i)   O(N_shards) – negligible at N≤32.
//
// We also keep a virtual-node consistent-hash ring as a fallback when shards
// are heterogeneous in weight.

#include <cstdint>
#include <cstring>
#include <vector>
#include <algorithm>
#include <string_view>
#include "common/types.hpp"

namespace mktdata {

// ─── Fast non-cryptographic hash (MurmurHash3 finalizer mix) ─────────────────
inline uint64_t mix64(uint64_t h) noexcept {
    h ^= h >> 33;
    h *= 0xff51afd7ed558ccdULL;
    h ^= h >> 33;
    h *= 0xc4ceb9fe1a85ec53ULL;
    h ^= h >> 33;
    return h;
}

// Hash a byte range into a 64-bit value, seeded.
inline uint64_t hash_bytes(const void* data, size_t len, uint64_t seed = 0) noexcept {
    const uint8_t* p = static_cast<const uint8_t*>(data);
    uint64_t h = seed ^ (len * 0x9e3779b97f4a7c15ULL);
    size_t i = 0;
    // 8-byte chunks
    for (; i + 8 <= len; i += 8) {
        uint64_t block;
        std::memcpy(&block, p + i, 8);
        h ^= mix64(block);
        h = h * 6364136223846793005ULL + 1442695040888963407ULL;
    }
    // remaining bytes
    uint64_t tail = 0;
    std::memcpy(&tail, p + i, len - i);
    h ^= mix64(tail ^ (static_cast<uint64_t>(len - i) << 56));
    return mix64(h);
}

inline uint64_t hash_symbol(const Symbol& sym) noexcept {
    return hash_bytes(sym.data, SYMBOL_LEN);
}

inline uint64_t hash_symbol(std::string_view s) noexcept {
    return hash_bytes(s.data(), s.size());
}

// ─── Rendezvous (HRW) hasher ─────────────────────────────────────────────────
// Returns the shard index [0, num_shards) for a given symbol.
// Thread-safe and branchless on the hot path.
inline uint32_t hrw_shard(const Symbol& sym, uint32_t num_shards) noexcept {
    uint64_t sym_hash = hash_symbol(sym);
    uint64_t best_score = 0;
    uint32_t best_shard = 0;
    for (uint32_t i = 0; i < num_shards; ++i) {
        // Combine symbol hash and shard index with a distinct seed per shard
        uint64_t score = mix64(sym_hash ^ mix64(static_cast<uint64_t>(i) * 0xdeadbeefcafeULL));
        if (score > best_score) {
            best_score = score;
            best_shard = i;
        }
    }
    return best_shard;
}

// Convenience overload for string_view
inline uint32_t hrw_shard(std::string_view sym_str, uint32_t num_shards) noexcept {
    Symbol sym(sym_str);
    return hrw_shard(sym, num_shards);
}

// ─── Consistent hash ring (virtual-node approach) ────────────────────────────
// Used by the Python control plane and by monitoring tools to display
// symbol→shard distribution. The C++ hot path uses hrw_shard() directly.
class ConsistentHashRing {
public:
    struct VNode {
        uint64_t hash;
        uint32_t shard_id;
    };

    ConsistentHashRing() = default;

    // Build a ring for `num_shards` shards, each with `vnodes_per_shard` virtual nodes.
    void build(uint32_t num_shards, uint32_t vnodes_per_shard = 150) {
        ring_.clear();
        ring_.reserve(num_shards * vnodes_per_shard);
        for (uint32_t s = 0; s < num_shards; ++s) {
            for (uint32_t v = 0; v < vnodes_per_shard; ++v) {
                char key[32];
                snprintf(key, sizeof(key), "shard:%u:vnode:%u", s, v);
                ring_.push_back({hash_bytes(key, strlen(key)), s});
            }
        }
        std::sort(ring_.begin(), ring_.end(),
                  [](const VNode& a, const VNode& b){ return a.hash < b.hash; });
    }

    // Remove shard from the ring (for rebalancing after shard death).
    void remove_shard(uint32_t shard_id) {
        ring_.erase(std::remove_if(ring_.begin(), ring_.end(),
            [shard_id](const VNode& v){ return v.shard_id == shard_id; }),
            ring_.end());
    }

    // Add shard back (after restart).
    void add_shard(uint32_t shard_id, uint32_t vnodes_per_shard = 150) {
        for (uint32_t v = 0; v < vnodes_per_shard; ++v) {
            char key[32];
            snprintf(key, sizeof(key), "shard:%u:vnode:%u", shard_id, v);
            ring_.push_back({hash_bytes(key, strlen(key)), shard_id});
        }
        std::sort(ring_.begin(), ring_.end(),
                  [](const VNode& a, const VNode& b){ return a.hash < b.hash; });
    }

    uint32_t lookup(std::string_view sym) const noexcept {
        if (ring_.empty()) return 0;
        uint64_t h = hash_symbol(sym);
        auto it = std::lower_bound(ring_.begin(), ring_.end(), h,
            [](const VNode& v, uint64_t val){ return v.hash < val; });
        if (it == ring_.end()) it = ring_.begin();
        return it->shard_id;
    }

    // Returns symbol→shard mapping for a given set of symbols
    std::vector<std::pair<std::string, uint32_t>>
    assign_symbols(const std::vector<std::string>& symbols) const {
        std::vector<std::pair<std::string, uint32_t>> result;
        result.reserve(symbols.size());
        for (const auto& sym : symbols)
            result.emplace_back(sym, lookup(sym));
        return result;
    }

    const std::vector<VNode>& ring() const noexcept { return ring_; }
    bool empty() const noexcept { return ring_.empty(); }

private:
    std::vector<VNode> ring_;
};

} // namespace mktdata
