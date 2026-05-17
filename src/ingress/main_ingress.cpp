// ─── Ingress process entry point ─────────────────────────────────────────────
//
// Usage: ingress <config.yaml>
//
// Responsibilities:
//   1. Load config and create SHM segments for all shards.
//   2. Start the Binance WebSocket feed.
//   3. Route parsed L2 diffs to per-shard ring buffers.
//   4. Poll the control-block command ring for runtime directives.
//   5. Handle SIGTERM / SIGINT for graceful shutdown.

#include "ingress/binance_feed.hpp"
#include "common/config.hpp"
#include "common/utils.hpp"
#include "control/control_block.hpp"
#include "shm/shm_manager.hpp"

#include <csignal>
#include <cstdlib>
#include <atomic>
#include <thread>
#include <chrono>
#include <iostream>

using namespace mktdata;

static std::atomic<bool> g_shutdown{false};

static void signal_handler(int) {
    g_shutdown.store(true);
}

int main(int argc, char* argv[]) {
    if (argc < 2) {
        std::cerr << "Usage: ingress <config.yaml>\n";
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

    LOG_INFO("Ingress starting: %u shards, %zu symbols",
             cfg.shards.count, cfg.ingress.symbols.size());

    // ── Create / initialize control block ─────────────────────────────────────
    auto ctrl_seg = ShmSegment::create(seg_control(), CONTROL_BLOCK_SIZE);
    auto* ctrl = static_cast<ControlBlock*>(ctrl_seg.ptr());
    ctrl->init(cfg.shards.count, static_cast<uint32_t>(cfg.ingress.symbols.size()));

    // Populate symbol assignment table using HRW hashing
    for (size_t i = 0; i < cfg.ingress.symbols.size(); ++i) {
        Symbol sym(cfg.ingress.symbols[i]);
        uint32_t shard = hrw_shard(sym, cfg.shards.count);
        ctrl->symbols[i] = {sym, shard, 1};
        LOG_DEBUG("  %s → shard %u", cfg.ingress.symbols[i].c_str(), shard);
    }

    // ── Start feed ────────────────────────────────────────────────────────────
    BinanceFeed feed(cfg);
    feed.start();

    // ── Stats reporting + command polling loop ────────────────────────────────
    auto last_stats = std::chrono::steady_clock::now();
    while (!g_shutdown.load()) {
        std::this_thread::sleep_for(std::chrono::milliseconds(100));

        // Poll control commands
        ControlCommand cmd{};
        while (ctrl->cmd_ring.pop(cmd)) {
            switch (cmd.cmd) {
            case CtrlCmd::GRACEFUL_STOP:
                LOG_INFO("Received GRACEFUL_STOP from control plane");
                g_shutdown.store(true);
                break;
            default:
                LOG_WARN("Ingress received unhandled cmd %u", (unsigned)cmd.cmd);
                break;
            }
        }

        // Periodic stats
        auto now = std::chrono::steady_clock::now();
        if (now - last_stats >= std::chrono::seconds(5)) {
            auto s = feed.stats();
            LOG_INFO("Stats: recv=%lu routed=%lu dropped=%lu "
                     "reconnects=%lu snapshots=%lu gaps=%lu",
                     (unsigned long)s.msgs_received,
                     (unsigned long)s.msgs_routed,
                     (unsigned long)s.msgs_dropped,
                     (unsigned long)s.reconnects,
                     (unsigned long)s.snapshots_fetched,
                     (unsigned long)s.gaps_detected);
            last_stats = now;
        }
    }

    LOG_INFO("Ingress shutting down...");
    feed.stop();

    // Signal all shards to stop
    for (uint32_t i = 0; i < cfg.shards.count; ++i) {
        ControlCommand stop_cmd{};
        stop_cmd.cmd      = CtrlCmd::GRACEFUL_STOP;
        stop_cmd.shard_id = i;
        ctrl->cmd_ring.push(stop_cmd);
    }

    LOG_INFO("Ingress stopped.");
    return 0;
}
