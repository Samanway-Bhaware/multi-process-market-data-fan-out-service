// ─── Config loading (YAML via yaml-cpp) ──────────────────────────────────────
#include "common/config.hpp"
#include "common/utils.hpp"

#include <yaml-cpp/yaml.h>
#include <stdexcept>
#include <filesystem>

namespace mktdata {

Config Config::load(const std::string& path) {
    if (!std::filesystem::exists(path))
        throw std::runtime_error("Config file not found: " + path);

    YAML::Node root;
    try {
        root = YAML::LoadFile(path);
    } catch (const YAML::Exception& ex) {
        throw std::runtime_error("YAML parse error: " + std::string(ex.what()));
    }

    Config cfg;

    // ── ingress ───────────────────────────────────────────────────────────────
    if (auto n = root["ingress"]) {
        if (n["ws_host"])      cfg.ingress.ws_host   = n["ws_host"].as<std::string>();
        if (n["ws_port"])      cfg.ingress.ws_port   = n["ws_port"].as<std::string>();
        if (n["rest_host"])    cfg.ingress.rest_host = n["rest_host"].as<std::string>();
        if (n["rest_port"])    cfg.ingress.rest_port = n["rest_port"].as<std::string>();
        if (n["reconnect_delay_ms"])
            cfg.ingress.reconnect_delay_ms = n["reconnect_delay_ms"].as<int>();
        if (n["snapshot_depth_limit"])
            cfg.ingress.snapshot_depth_limit = n["snapshot_depth_limit"].as<int>();
        if (n["symbols"]) {
            for (const auto& sym : n["symbols"])
                cfg.ingress.symbols.push_back(sym.as<std::string>());
        }
    }

    // ── shards ────────────────────────────────────────────────────────────────
    if (auto n = root["shards"]) {
        if (n["count"])          cfg.shards.count          = n["count"].as<uint32_t>();
        if (n["ring_capacity"])  cfg.shards.ring_capacity  = n["ring_capacity"].as<uint64_t>();
        if (n["use_hugepages"])  cfg.shards.use_hugepages  = n["use_hugepages"].as<bool>();
        if (n["cpu_base"])       cfg.shards.cpu_base       = n["cpu_base"].as<int>();
        if (n["pin_cpus"])       cfg.shards.pin_cpus       = n["pin_cpus"].as<bool>();
    }

    // ── consumers ─────────────────────────────────────────────────────────────
    if (auto n = root["consumers"]) {
        if (n["max_count"])        cfg.consumers.max_count        = n["max_count"].as<uint32_t>();
        if (n["initial_credits"])  cfg.consumers.initial_credits  = n["initial_credits"].as<int64_t>();
        if (n["refill_threshold"]) cfg.consumers.refill_threshold = n["refill_threshold"].as<int64_t>();
        if (n["bp_timeout_ms"])    cfg.consumers.bp_timeout_ms    = n["bp_timeout_ms"].as<int>();
        if (n["backpressure_policy"]) {
            std::string pol = n["backpressure_policy"].as<std::string>();
            if      (pol == "DROP_NEWEST") cfg.consumers.backpressure_policy = BackpressurePolicy::DROP_NEWEST;
            else if (pol == "DROP_OLDEST") cfg.consumers.backpressure_policy = BackpressurePolicy::DROP_OLDEST;
            else                           cfg.consumers.backpressure_policy = BackpressurePolicy::BLOCK;
        }
    }

    // ── conflation ────────────────────────────────────────────────────────────
    if (auto n = root["conflation"]) {
        if (n["default"]) {
            std::string pol = n["default"].as<std::string>();
            cfg.conflation.default_policy =
                (pol == "TOP_OF_BOOK") ? ConflationPolicy::TOP_OF_BOOK
                                       : ConflationPolicy::FULL_L2;
        }
        for (const auto& kv : n) {
            std::string key = kv.first.as<std::string>();
            if (key == "default") continue;
            std::string val = kv.second.as<std::string>();
            cfg.conflation.symbol_policies[key] =
                (val == "TOP_OF_BOOK") ? ConflationPolicy::TOP_OF_BOOK
                                       : ConflationPolicy::FULL_L2;
        }
    }

    // ── health ────────────────────────────────────────────────────────────────
    if (auto n = root["health"]) {
        if (n["heartbeat_interval_ms"])
            cfg.health.heartbeat_interval_ms = n["heartbeat_interval_ms"].as<int>();
        if (n["dead_threshold_ms"])
            cfg.health.dead_threshold_ms = n["dead_threshold_ms"].as<int>();
        if (n["recovery_timeout_ms"])
            cfg.health.recovery_timeout_ms = n["recovery_timeout_ms"].as<int>();
    }

    return cfg;
}

void Config::validate() const {
    if (ingress.symbols.empty())
        throw std::runtime_error("No symbols configured");
    if (!is_pow2(shards.ring_capacity))
        throw std::runtime_error("shards.ring_capacity must be a power of 2");
    if (shards.count == 0 || shards.count > MAX_SHARDS)
        throw std::runtime_error("shards.count out of range [1, 32]");
    if (consumers.max_count == 0 || consumers.max_count > MAX_CONSUMERS)
        throw std::runtime_error("consumers.max_count out of range [1, 64]");
    if (consumers.initial_credits <= 0)
        throw std::runtime_error("consumers.initial_credits must be positive");
}

} // namespace mktdata
