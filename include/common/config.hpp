#pragma once
#include <cstdint>
#include <string>
#include <vector>
#include <unordered_map>
#include "types.hpp"

namespace mktdata {

struct IngressConfig {
    std::string ws_host       = "stream.binance.com";
    std::string ws_port       = "9443";
    std::string rest_host     = "api.binance.com";
    std::string rest_port     = "443";
    std::vector<std::string> symbols;
    int reconnect_delay_ms    = 1000;
    int snapshot_depth_limit  = 1000;   // REST depth?limit=N
};

struct ShardConfig {
    uint32_t count                    = 8;
    uint64_t ring_capacity            = 65536;   // must be power of 2
    bool     use_hugepages            = false;
    int      cpu_base                 = 0;       // shard N pins to cpu_base + N
    bool     pin_cpus                 = true;
};

// ─── Backpressure policy ──────────────────────────────────────────────────────
// Controls producer behaviour when the egress ring is full or credits are zero.
//
//   BLOCK        – spin until a slot is free. After bp_timeout_ms, drop the
//                  message and log a warning.  This is the default because it
//                  preserves ordering for FULL_L2 consumers; the timeout
//                  prevents unbounded stalls.
//
//   DROP_NEWEST  – silently discard the incoming update.  The oldest buffered
//                  data remains intact.  Use for very bursty feeds where
//                  consumers can tolerate skipped events (TOP_OF_BOOK only).
//
//   DROP_OLDEST  – evict the oldest unconsumed slot and write the new message
//                  in its place.  The consumer detects eviction via the
//                  ring-buffer sequence protocol and syncs forward.
//                  WARNING: intentionally lossy; evicted updates are gone.
enum class BackpressurePolicy : uint8_t {
    BLOCK       = 0,
    DROP_NEWEST = 1,
    DROP_OLDEST = 2,
};

struct ConsumerConfig {
    uint32_t          max_count          = 16;
    int64_t           initial_credits    = 8192;   // per-consumer credit budget
    int64_t           refill_threshold   = 4096;   // consumer batch-refills here
    BackpressurePolicy backpressure_policy = BackpressurePolicy::BLOCK;
    int               bp_timeout_ms      = 100;    // BLOCK spins for at most this long
                                                   // before dropping and logging
};

struct ConflationConfig {
    ConflationPolicy default_policy = ConflationPolicy::FULL_L2;
    // symbol-specific overrides: "BTCUSDT" -> TOP_OF_BOOK
    std::unordered_map<std::string, ConflationPolicy> symbol_policies;
};

struct HealthConfig {
    int heartbeat_interval_ms = 100;
    int dead_threshold_ms     = 1000;
    int recovery_timeout_ms   = 5000;
};

struct Config {
    IngressConfig  ingress;
    ShardConfig    shards;
    ConsumerConfig consumers;
    ConflationConfig conflation;
    HealthConfig   health;

    // Load from YAML file; returns false + logs error on failure.
    static Config load(const std::string& path);

    // Validates invariants; throws std::runtime_error on violation.
    void validate() const;

    ConflationPolicy policy_for(std::string_view symbol) const {
        auto it = conflation.symbol_policies.find(std::string(symbol));
        if (it != conflation.symbol_policies.end()) return it->second;
        return conflation.default_policy;
    }
};

} // namespace mktdata
