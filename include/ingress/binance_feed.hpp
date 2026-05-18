#pragma once
// ─── Binance WebSocket diff-depth feed ingress ───────────────────────────────
//
// Connects to wss://stream.binance.com:9443/stream?streams=<sym>@depth/<sym>@depth/...
// Parses depthUpdate events, converts prices to fixed-point, and writes L2Diff
// messages into per-shard shared-memory ring buffers.
//
// Snapshot recovery:
//   GET https://api.binance.com/api/v3/depth?symbol=<SYM>&limit=1000
//   Called by SnapshotRequestFn when SymbolSequenceTracker detects a gap.

#include <string>
#include <vector>
#include <memory>
#include <thread>
#include <functional>
#include <atomic>
#include <unordered_map>

#include <boost/asio/io_context.hpp>
#include <boost/asio/ssl/context.hpp>

#include "common/config.hpp"
#include "common/types.hpp"
#include "shm/shm_manager.hpp"
#include "shm/ring_buffer.hpp"
#include "hash/consistent_hash.hpp"
#include "shard/sequence_tracker.hpp"

namespace mktdata {

// ─── Per-shard ring buffer handle ────────────────────────────────────────────
struct ShardWriter {
    std::unique_ptr<ShmSegment> seg;
    RingBuffer                  ring;
    uint32_t                    shard_id;
};

// ─── Binance depth feed ───────────────────────────────────────────────────────
class BinanceFeed {
public:
    explicit BinanceFeed(const Config& cfg);
    ~BinanceFeed();

    // Start the feed (non-blocking; spawns internal threads).
    void start();

    // Graceful stop.
    void stop();

    bool is_running() const noexcept { return running_.load(); }

    // Stats
    struct Stats {
        uint64_t msgs_received   = 0;
        uint64_t msgs_routed     = 0;
        uint64_t msgs_dropped    = 0;   // ring full
        uint64_t reconnects      = 0;
        uint64_t snapshots_fetched = 0;
        uint64_t gaps_detected   = 0;
    };
    Stats stats() const noexcept { return stats_; }

private:
    void run_feed_loop();
    void do_connect();
    void on_message(std::string_view raw_json, uint64_t ingress_ts);
    bool parse_depth_update(std::string_view json, L2Diff& out);
    void route_to_shard(const L2Diff& diff);

    // Snapshot recovery (called from sequence tracker callbacks)
    void request_snapshot(const Symbol& sym);
    void fetch_and_apply_snapshot(const Symbol& sym);

    // Write an L2Diff into the correct shard ring buffer
    void write_to_shard(uint32_t shard_id, const L2Diff& diff, MsgType type);

    const Config& cfg_;
    std::vector<ShardWriter> shard_writers_;
    std::unordered_map<std::string, std::unique_ptr<SymbolSequenceTracker>> trackers_;
    ConsistentHashRing hash_ring_;

    boost::asio::io_context        ioc_;
    boost::asio::ssl::context      ssl_ctx_;

    std::thread        feed_thread_;
    std::atomic<bool>  running_{false};
    std::atomic<bool>  stop_requested_{false};

    Stats stats_{};
};

} // namespace mktdata
