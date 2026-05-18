// ─── Shard worker implementation ─────────────────────────────────────────────
//
// Each shard worker:
//   1. Attaches to its own ingress ring buffer  (/mktdata_i2s_N)
//   2. Attaches to consumer ring buffers        (/mktdata_sN_cM)
//   3. Reads L2 diffs from ingress ring
//   4. Maintains per-symbol order books
//   5. Applies conflation policy (FULL_L2 vs TOP_OF_BOOK)
//   6. Writes processed updates to all registered consumers
//   7. Detects sequence gaps and forwards snapshots for recovery
//   8. Emits heartbeats to the control block every 100ms

#include "common/config.hpp"
#include "common/types.hpp"
#include "common/utils.hpp"
#include "shm/ring_buffer.hpp"
#include "shm/shm_manager.hpp"
#include "shard/order_book.hpp"
#include "shard/sequence_tracker.hpp"
#include "control/control_block.hpp"
#include "hash/consistent_hash.hpp"

#include <unordered_map>
#include <vector>
#include <memory>
#include <atomic>
#include <csignal>
#include <cstdlib>
#include <iostream>
#include <thread>
#include <chrono>
#include <sys/types.h>
#include <unistd.h>

using namespace mktdata;

// ─── Global shutdown flag ─────────────────────────────────────────────────────
static std::atomic<bool> g_shutdown{false};
static void signal_handler(int) { g_shutdown.store(true); }

// ─── Consumer egress slot ─────────────────────────────────────────────────────
struct ConsumerEgress {
    std::unique_ptr<ShmSegment> seg;
    RingBuffer                  ring;
    uint32_t                    consumer_id;
    uint64_t                    read_cursor{0};    // not used by shard
    uint64_t                    msgs_written{0};
};

// ─── Per-symbol shard state ───────────────────────────────────────────────────
struct SymbolState {
    OrderBook          book;
    ConflationPolicy   policy;
    uint64_t           last_delivered_id{0};  // for conflation dedup

    explicit SymbolState(Symbol sym, ConflationPolicy p)
        : book(sym), policy(p) {}
};

// ─── ShardWorker ─────────────────────────────────────────────────────────────
class ShardWorker {
public:
    ShardWorker(uint32_t shard_id, const Config& cfg,
                ControlBlock* ctrl_block)
        : shard_id_(shard_id)
        , cfg_(cfg)
        , ctrl_block_(ctrl_block)
    {}

    void setup() {
        // ── Attach ingress ring ───────────────────────────────────────────────
        const size_t ring_bytes = RingBuffer::required_bytes(cfg_.shards.ring_capacity);
        ingress_seg_ = std::make_unique<ShmSegment>(
            ShmSegment::attach(seg_ingress_to_shard(shard_id_), ring_bytes));
        ingress_seg_->mlock_pages();
        ingress_ = RingBuffer::attach(ingress_seg_->ptr());
        read_cursor_ = ingress_.read_cursor_snapshot();

        // ── Create consumer egress rings ──────────────────────────────────────
        for (uint32_t c = 0; c < cfg_.consumers.max_count; ++c) {
            auto seg = std::make_unique<ShmSegment>(
                ShmSegment::create(seg_shard_to_consumer(shard_id_, c), ring_bytes));
            seg->mlock_pages();
            RingBuffer ring = RingBuffer::create(seg->ptr(), cfg_.shards.ring_capacity,
                                                  cfg_.consumers.initial_credits);
            egress_.push_back({std::move(seg), std::move(ring), c});
        }

        // ── Announce ourselves to control block ───────────────────────────────
        auto& ss = ctrl_block_->shards[shard_id_];
        ss.pid.store(static_cast<uint32_t>(getpid()), std::memory_order_relaxed);
        ss.state.store(2, std::memory_order_release);  // running

        LOG_INFO("Shard %u ready (pid=%u, consumers=%u)",
                 shard_id_, (unsigned)getpid(), cfg_.consumers.max_count);
    }

    void run() {
        auto last_heartbeat = std::chrono::steady_clock::now();

        while (!g_shutdown.load()) {
            // ── Drain ingress ring ────────────────────────────────────────────
            bool any = false;
            for (int budget = 256; budget-- && !g_shutdown.load(); ) {
                const RingSlot* slot = ingress_.try_peek(read_cursor_);
                if (!slot) break;
                any = true;
                process_slot(*slot);
                ingress_.commit_read(read_cursor_++);
                ++msgs_processed_;
            }

            // ── Poll control commands ─────────────────────────────────────────
            ControlCommand cmd{};
            while (ctrl_block_->cmd_ring.pop(cmd)) {
                if (cmd.shard_id != shard_id_ && cmd.shard_id != UINT32_MAX) continue;
                handle_command(cmd);
            }

            // ── Heartbeat ─────────────────────────────────────────────────────
            auto now = std::chrono::steady_clock::now();
            if (now - last_heartbeat >=
                    std::chrono::milliseconds(cfg_.health.heartbeat_interval_ms)) {
                auto& ss = ctrl_block_->shards[shard_id_];
                ss.heartbeat_ns.store(wall_ns(), std::memory_order_release);
                ss.msgs_processed.store(msgs_processed_, std::memory_order_relaxed);
                ss.gaps_detected.store(gaps_detected_, std::memory_order_relaxed);
                last_heartbeat = now;
            }

            if (!any) spin_hint();
        }

        // ── Drain state ───────────────────────────────────────────────────────
        auto& ss = ctrl_block_->shards[shard_id_];
        ss.state.store(0, std::memory_order_release);
        LOG_INFO("Shard %u stopped (processed=%lu gaps=%lu)",
                 shard_id_,
                 (unsigned long)msgs_processed_,
                 (unsigned long)gaps_detected_);
    }

private:
    // ── Process one slot from the ingress ring ────────────────────────────────
    void process_slot(const RingSlot& slot) {
        const auto& hdr = slot.header;
        switch (hdr.type) {
        case MsgType::L2_DIFF: {
            L2Diff diff;
            std::memcpy(&diff, slot.payload, sizeof(L2Diff));
            // ingress_ts_ns is already in the payload (set at WebSocket recv);
            // also propagate from header for robustness in case of older writers.
            if (diff.ingress_ts_ns == 0)
                diff.ingress_ts_ns = slot.header.ingress_ts_ns;
            on_l2_diff(diff);
            break;
        }
        case MsgType::SNAPSHOT: {
            Snapshot snap;
            static_assert(sizeof(Snapshot) == sizeof(L2Diff));
            std::memcpy(&snap, slot.payload, sizeof(Snapshot));
            on_snapshot(snap);
            break;
        }
        case MsgType::HEARTBEAT:
        case MsgType::CONTROL:
            break;
        }
    }

    // ── Handle incoming L2 diff ───────────────────────────────────────────────
    void on_l2_diff(const L2Diff& diff) {
        std::string key(diff.symbol.view());
        auto& state = get_or_create_state(diff.symbol);

        auto& tracker = get_or_create_tracker(diff.symbol);
        tracker.on_diff(diff, [&](const L2Diff& ready) {
            state.book.apply(ready);
            deliver_update(state, ready.first_update_id, ready.last_update_id,
                           ready.ingress_ts_ns);
        });
    }

    // ── Handle incoming snapshot ──────────────────────────────────────────────
    void on_snapshot(const Snapshot& snap) {
        auto& state = get_or_create_state(snap.symbol);
        state.book.reset(snap);

        auto& tracker = get_or_create_tracker(snap.symbol);
        tracker.on_snapshot(snap, [&](const L2Diff& buffered) {
            state.book.apply(buffered);
            deliver_update(state, buffered.first_update_id, buffered.last_update_id,
                           buffered.ingress_ts_ns);
        });
    }

    // ── Deliver an update to all consumers ───────────────────────────────────
    // ingress_ts is the t_ingress stamp from WebSocket recv, preserved end-to-end
    // so consumers can compute exact ingress-to-egress latency.
    void deliver_update(SymbolState& state,
                        uint64_t first_id, uint64_t last_id,
                        uint64_t ingress_ts) {
        if (last_id <= state.last_delivered_id) return;  // conflation dedup

        const bool tob = (state.policy == ConflationPolicy::TOP_OF_BOOK);
        L2Diff out{};
        state.book.fill_update(out, tob, first_id, last_id);
        out.ingress_ts_ns       = ingress_ts;  // preserve original t_ingress
        state.last_delivered_id = last_id;

        const uint64_t bp_timeout_ns =
            static_cast<uint64_t>(cfg_.consumers.bp_timeout_ms) * 1'000'000ULL;

        // Write to all consumer ring buffers using configured backpressure policy
        for (auto& eg : egress_) {
            RingSlot* slot = nullptr;
            switch (cfg_.consumers.backpressure_policy) {
            case BackpressurePolicy::BLOCK:
                slot = eg.ring.try_claim_block(bp_timeout_ns);
                break;
            case BackpressurePolicy::DROP_OLDEST:
                slot = eg.ring.try_claim_drop_oldest();
                break;
            case BackpressurePolicy::DROP_NEWEST:
            default:
                slot = eg.ring.try_claim();
                break;
            }
            if (!slot) continue;

            slot->header.type          = MsgType::L2_DIFF;
            slot->header.shard_id      = static_cast<uint8_t>(shard_id_);
            slot->header.flags         = 0;
            slot->header.frag_count    = 1;
            slot->header.payload_bytes = sizeof(L2Diff);
            slot->header.ingress_ts_ns = out.ingress_ts_ns;
            std::memcpy(slot->payload, &out, sizeof(L2Diff));
            eg.ring.commit_write(slot);
            ++eg.msgs_written;
        }
    }

    // ── Command handling ──────────────────────────────────────────────────────
    void handle_command(const ControlCommand& cmd) {
        switch (cmd.cmd) {
        case CtrlCmd::GRACEFUL_STOP:
            g_shutdown.store(true);
            break;
        case CtrlCmd::SET_CONFLATION: {
            std::string key(cmd.symbol.view());
            auto it = symbol_states_.find(key);
            if (it != symbol_states_.end()) {
                it->second.policy = static_cast<ConflationPolicy>(cmd.arg1);
                LOG_INFO("Shard %u: conflation for %s set to %u",
                         shard_id_, key.c_str(), (unsigned)cmd.arg1);
            }
            break;
        }
        default:
            break;
        }
    }

    // ── State helpers ─────────────────────────────────────────────────────────
    SymbolState& get_or_create_state(const Symbol& sym) {
        std::string key(sym.view());
        auto it = symbol_states_.find(key);
        if (it != symbol_states_.end()) return it->second;
        ConflationPolicy p = cfg_.policy_for(sym.view());
        auto [jt, ok] = symbol_states_.emplace(key, SymbolState{sym, p});
        return jt->second;
    }

    SymbolSequenceTracker& get_or_create_tracker(const Symbol& sym) {
        std::string key(sym.view());
        auto it = trackers_.find(key);
        if (it != trackers_.end()) return *it->second;
        // Snapshot requests from shard: we just log; the ingress process
        // handles actual snapshot fetches.  Alternatively, the shard can
        // write a CONTROL message back onto the control-block command ring.
        auto [jt, ok] = trackers_.emplace(key,
            std::make_unique<SymbolSequenceTracker>(sym,
                [this](const Symbol& s) {
                    // Request snapshot via control block
                    ControlCommand cmd{};
                    cmd.cmd      = CtrlCmd::SNAPSHOT_REQUEST;
                    cmd.shard_id = shard_id_;
                    cmd.symbol   = s;
                    ctrl_block_->cmd_ring.push(cmd);
                    ++gaps_detected_;
                }));
        return *jt->second;
    }

    uint32_t     shard_id_;
    const Config& cfg_;
    ControlBlock* ctrl_block_;

    std::unique_ptr<ShmSegment> ingress_seg_;
    RingBuffer                  ingress_{RingBuffer::attach(nullptr)};
    uint64_t                    read_cursor_{0};

    std::vector<ConsumerEgress> egress_;

    std::unordered_map<std::string, SymbolState>                    symbol_states_;
    std::unordered_map<std::string, std::unique_ptr<SymbolSequenceTracker>> trackers_;

    uint64_t msgs_processed_{0};
    uint64_t gaps_detected_{0};
};

// ─── main ────────────────────────────────────────────────────────────────────
int main(int argc, char* argv[]) {
    if (argc < 3) {
        std::cerr << "Usage: shard_worker <config.yaml> <shard_id>\n";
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

    uint32_t shard_id = static_cast<uint32_t>(std::atoi(argv[2]));
    if (shard_id >= cfg.shards.count) {
        std::cerr << "Invalid shard_id " << shard_id << '\n';
        return 1;
    }

    // Pin to CPU
    if (cfg.shards.pin_cpus) {
        int cpu = cfg.shards.cpu_base + static_cast<int>(shard_id);
        if (!pin_thread_to_cpu(cpu))
            LOG_WARN("Could not pin shard %u to CPU %d", shard_id, cpu);
        else
            LOG_INFO("Shard %u pinned to CPU %d", shard_id, cpu);
    }

    // Attach control block
    ShmSegment ctrl_seg = ShmSegment::attach(seg_control(), CONTROL_BLOCK_SIZE);
    auto* ctrl = static_cast<ControlBlock*>(ctrl_seg.ptr());
    if (!ctrl->valid()) {
        std::cerr << "Control block not initialized (start ingress first)\n";
        return 1;
    }

    ShardWorker worker(shard_id, cfg, ctrl);
    worker.setup();
    worker.run();
    return 0;
}
