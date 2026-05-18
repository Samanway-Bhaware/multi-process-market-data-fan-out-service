// ─── Example consumer process ─────────────────────────────────────────────────
//
// Usage: consumer <config.yaml> <consumer_id>
//
// Attaches to all shard→consumer ring buffers for the given consumer_id,
// drains them, and prints ingress-to-egress latency percentiles every 5s.
//
// This is the reference implementation; real consumers embed the same
// ring-buffer attach + drain loop in their own processes.

#include "common/config.hpp"
#include "common/types.hpp"
#include "common/utils.hpp"
#include "shm/ring_buffer.hpp"
#include "shm/shm_manager.hpp"

#include <csignal>
#include <cstdlib>
#include <iostream>
#include <vector>
#include <memory>
#include <thread>
#include <chrono>
#include <algorithm>
#include <numeric>
#include <atomic>

using namespace mktdata;

static std::atomic<bool> g_shutdown{false};
static void signal_handler(int) { g_shutdown.store(true); }

// ─── Latency histogram (lock-free, nanosecond buckets) ───────────────────────
struct LatencyStats {
    static constexpr size_t HIST_BUCKETS = 16384;   // 0–16383 µs
    uint64_t buckets[HIST_BUCKETS]{};
    uint64_t count{0};
    uint64_t sum_ns{0};

    void record(uint64_t latency_ns) noexcept {
        uint64_t us = latency_ns / 1000;
        size_t b = std::min(us, (uint64_t)HIST_BUCKETS - 1);
        buckets[b]++;
        sum_ns += latency_ns;
        ++count;
    }

    uint64_t percentile_us(double pct) const noexcept {
        if (count == 0) return 0;
        uint64_t target = static_cast<uint64_t>(count * pct);
        uint64_t acc = 0;
        for (size_t i = 0; i < HIST_BUCKETS; ++i) {
            acc += buckets[i];
            if (acc >= target) return static_cast<uint64_t>(i);
        }
        return HIST_BUCKETS - 1;
    }

    double mean_us() const noexcept {
        return count ? static_cast<double>(sum_ns) / count / 1000.0 : 0.0;
    }
};

int main(int argc, char* argv[]) {
    if (argc < 3) {
        std::cerr << "Usage: consumer <config.yaml> <consumer_id>\n";
        return 1;
    }

    std::signal(SIGTERM, signal_handler);
    std::signal(SIGINT,  signal_handler);

    Config cfg;
    try {
        cfg = Config::load(argv[1]);
        cfg.validate();
    } catch (const std::exception& ex) {
        std::cerr << "Config error: " << ex.what() << '\n';
        return 1;
    }

    uint32_t consumer_id = static_cast<uint32_t>(std::atoi(argv[2]));
    if (consumer_id >= cfg.consumers.max_count) {
        std::cerr << "Invalid consumer_id " << consumer_id << '\n';
        return 1;
    }

    // ── Attach to per-shard ring buffers ──────────────────────────────────────
    const size_t ring_bytes = RingBuffer::required_bytes(cfg.shards.ring_capacity);
    struct ShardReader {
        std::unique_ptr<ShmSegment> seg;
        RingBuffer                  ring;
        uint64_t                    cursor{0};
        uint32_t                    shard_id;
        // Fragment reassembly state for oversized messages
        std::vector<uint8_t>        frag_buf;
        MsgType                     frag_type{MsgType::L2_DIFF};
        uint8_t                     frag_total{0};
        uint8_t                     frag_seen{0};
        uint64_t                    frag_ingress_ts{0};
    };

    std::vector<ShardReader> readers;
    readers.reserve(cfg.shards.count);
    bool attached = false;
    while (!attached && !g_shutdown.load()) {
        bool ok = true;
        for (uint32_t s = 0; s < cfg.shards.count; ++s) {
            try {
                auto seg = std::make_unique<ShmSegment>(
                    ShmSegment::attach(seg_shard_to_consumer(s, consumer_id), ring_bytes));
                seg->mlock_pages();
                uint64_t cursor = RingBuffer::attach(seg->ptr()).read_cursor_snapshot();
                RingBuffer ring = RingBuffer::attach(seg->ptr());
                readers.push_back({std::move(seg), std::move(ring), cursor, s});
            } catch (...) {
                LOG_WARN("Waiting for shard %u ring buffer...", s);
                ok = false;
                readers.clear();
                break;
            }
        }
        if (ok) attached = true;
        else std::this_thread::sleep_for(std::chrono::milliseconds(500));
    }

    LOG_INFO("Consumer %u attached to %u shard ring buffers", consumer_id, cfg.shards.count);

    // ── Main consumption loop ─────────────────────────────────────────────────
    LatencyStats latency;
    uint64_t msgs_consumed = 0;
    uint64_t msgs_dropped  = 0;
    auto last_report = std::chrono::steady_clock::now();

    while (!g_shutdown.load()) {
        bool any = false;

        for (auto& rd : readers) {
            for (int budget = 128; budget--; ) {
                const RingSlot* slot = rd.ring.try_peek(rd.cursor);
                if (!slot) break;
                // t_egress stamped HERE – immediately after sequence-check passes,
                // before any payload processing. See WIRE_FORMAT.md for definition.
                MDFO_STAMP_EGRESS(t_egress);
                any = true;

                const auto& hdr = slot->header;
                const uint8_t* payload = slot->payload;

                if (hdr.flags == 0) {
                    // ── Single-slot message (common case) ────────────────────
                    uint64_t lat = t_egress - hdr.ingress_ts_ns;
                    latency.record(lat);

                    if (hdr.type == MsgType::L2_DIFF) {
                        L2Diff diff;
                        std::memcpy(&diff, payload, sizeof(L2Diff));
                        // Consumer application processes the update here.
                        (void)diff;
                    }
                } else if (hdr.flags & MSG_FRAG_FIRST) {
                    // ── First fragment of a multi-slot message ────────────────
                    rd.frag_buf.clear();
                    rd.frag_type       = hdr.type;
                    rd.frag_total      = hdr.frag_count;
                    rd.frag_seen       = 1;
                    rd.frag_ingress_ts = hdr.ingress_ts_ns;
                    rd.frag_buf.insert(rd.frag_buf.end(),
                                       payload, payload + hdr.payload_bytes);
                } else if (hdr.flags & (MSG_FRAG_CONT | MSG_FRAG_LAST)) {
                    // ── Continuation / last fragment ──────────────────────────
                    rd.frag_buf.insert(rd.frag_buf.end(),
                                       payload, payload + hdr.payload_bytes);
                    ++rd.frag_seen;

                    if ((hdr.flags & MSG_FRAG_LAST) ||
                        rd.frag_seen == rd.frag_total) {
                        uint64_t lat = t_egress - rd.frag_ingress_ts;
                        latency.record(lat);

                        if (rd.frag_type == MsgType::L2_DIFF &&
                            rd.frag_buf.size() >= sizeof(L2Diff)) {
                            L2Diff diff;
                            std::memcpy(&diff, rd.frag_buf.data(), sizeof(L2Diff));
                            (void)diff;
                        }
                        rd.frag_buf.clear();
                        rd.frag_seen  = 0;
                        rd.frag_total = 0;
                    }
                }

                rd.ring.commit_read(rd.cursor++);
                ++msgs_consumed;

                // Refill credits in batches
                if (msgs_consumed % static_cast<uint64_t>(cfg.consumers.refill_threshold) == 0) {
                    rd.ring.grant_credits(cfg.consumers.refill_threshold);
                }
            }
        }

        // ── Periodic latency report ───────────────────────────────────────────
        auto now_tp = std::chrono::steady_clock::now();
        if (now_tp - last_report >= std::chrono::seconds(5)) {
            LOG_INFO("Consumer %u: msgs=%lu  lat p50=%luµs p99=%luµs p999=%luµs mean=%.1fµs",
                     consumer_id,
                     (unsigned long)msgs_consumed,
                     (unsigned long)latency.percentile_us(0.50),
                     (unsigned long)latency.percentile_us(0.99),
                     (unsigned long)latency.percentile_us(0.999),
                     latency.mean_us());
            last_report = now_tp;
        }

        if (!any) spin_hint();
    }

    LOG_INFO("Consumer %u stopping (total=%lu dropped=%lu)",
             consumer_id, (unsigned long)msgs_consumed, (unsigned long)msgs_dropped);
    return 0;
}
