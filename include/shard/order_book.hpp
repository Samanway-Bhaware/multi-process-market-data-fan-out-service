#pragma once
// ─── In-memory order book maintained per symbol in each shard ────────────────
//
// Stores bids (descending price) and asks (ascending price) in sorted maps.
// On the hot path we only need to apply diffs and extract top-N levels —
// both O(K log K) where K is the number of changed levels.

#include <map>
#include <cstdint>
#include <algorithm>
#include "common/types.hpp"

namespace mktdata {

class OrderBook {
public:
    explicit OrderBook(Symbol sym) : symbol_(sym) {}

    // ── Apply a diff (add / update / remove) ─────────────────────────────────
    void apply(const L2Diff& diff) {
        for (int i = 0; i < diff.num_bids; ++i) {
            const auto& lvl = diff.bids[i];
            if (lvl.qty == 0)
                bids_.erase(lvl.price);
            else
                bids_[lvl.price] = lvl.qty;
        }
        for (int i = 0; i < diff.num_asks; ++i) {
            const auto& lvl = diff.asks[i];
            if (lvl.qty == 0)
                asks_.erase(lvl.price);
            else
                asks_[lvl.price] = lvl.qty;
        }
        last_update_id_ = diff.last_update_id;
    }

    // ── Reset to snapshot state ───────────────────────────────────────────────
    void reset(const Snapshot& snap) {
        bids_.clear();
        asks_.clear();
        for (int i = 0; i < snap.num_bids; ++i)
            bids_[snap.bids[i].price] = snap.bids[i].qty;
        for (int i = 0; i < snap.num_asks; ++i)
            asks_[snap.asks[i].price] = snap.asks[i].qty;
        last_update_id_ = snap.last_update_id;
    }

    // ── Fill an L2Diff for downstream delivery ────────────────────────────────
    // full_l2: fill up to MAX_LEVELS of each side.
    // top_of_book: fill only best bid and ask (1 level each).
    void fill_update(L2Diff& out, bool top_of_book = false,
                     uint64_t first_id = 0, uint64_t last_id = 0) const {
        out.symbol          = symbol_;
        out.first_update_id = first_id;
        out.last_update_id  = last_id ? last_id : last_update_id_;
        out.num_bids        = 0;
        out.num_asks        = 0;

        const size_t limit = top_of_book ? 1 : MAX_LEVELS;

        // Bids: highest first (rbegin)
        for (auto it = bids_.rbegin();
             it != bids_.rend() && out.num_bids < limit; ++it) {
            out.bids[out.num_bids++] = {it->first, it->second};
        }
        // Asks: lowest first (begin)
        for (auto it = asks_.begin();
             it != asks_.end() && out.num_asks < limit; ++it) {
            out.asks[out.num_asks++] = {it->first, it->second};
        }
    }

    // ── Accessors ────────────────────────────────────────────────────────────
    bool     empty()           const noexcept { return bids_.empty() && asks_.empty(); }
    uint64_t last_update_id()  const noexcept { return last_update_id_; }
    const Symbol& symbol()     const noexcept { return symbol_; }

    // Best bid / ask (returns {0,0} if book side is empty)
    PriceLevel best_bid() const noexcept {
        if (bids_.empty()) return {0, 0};
        auto it = bids_.rbegin();
        return {it->first, it->second};
    }
    PriceLevel best_ask() const noexcept {
        if (asks_.empty()) return {0, 0};
        auto it = asks_.begin();
        return {it->first, it->second};
    }

    // Sanity check: best bid must be below best ask
    bool is_crossed() const noexcept {
        if (bids_.empty() || asks_.empty()) return false;
        return bids_.rbegin()->first >= asks_.begin()->first;
    }

private:
    Symbol   symbol_;
    uint64_t last_update_id_ = 0;
    // Bids: key=price (highest = best), value=qty
    std::map<int64_t, int64_t> bids_;
    // Asks: key=price (lowest = best), value=qty
    std::map<int64_t, int64_t> asks_;
};

} // namespace mktdata
