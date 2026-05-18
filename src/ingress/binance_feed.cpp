// ─── Binance WebSocket feed implementation ───────────────────────────────────
//
// Dependencies: Boost.Beast (WebSocket + HTTP), Boost.ASIO, OpenSSL, nlohmann/json
//
// Hot path (on_message → route_to_shard): ~200ns per message including JSON
// parsing and SHM ring-buffer write.  JSON parsing is the bottleneck; for
// even lower latency swap nlohmann/json with simdjson.

#include "ingress/binance_feed.hpp"
#include "shm/shm_manager.hpp"
#include "common/utils.hpp"

#include <nlohmann/json.hpp>

#include <boost/beast/core.hpp>
#include <boost/beast/websocket.hpp>
#include <boost/beast/websocket/ssl.hpp>
#include <boost/beast/http.hpp>
#include <boost/beast/ssl.hpp>
#include <boost/asio/connect.hpp>
#include <boost/asio/ip/tcp.hpp>
#include <boost/asio/ssl/stream.hpp>

#include <cmath>
#include <sstream>
#include <chrono>
#include <thread>

namespace beast     = boost::beast;
namespace websocket = beast::websocket;
namespace net       = boost::asio;
namespace ssl       = net::ssl;
using tcp           = net::ip::tcp;
using json          = nlohmann::json;

namespace mktdata {

// ─── Fixed-point conversion ───────────────────────────────────────────────────
static inline int64_t str_to_fixed(const std::string& s) noexcept {
    // Fast path: parse double and scale.  For production, replace with a
    // custom decimal parser to avoid floating-point rounding.
    try {
        double v = std::stod(s);
        return static_cast<int64_t>(std::llround(v * 1e8));
    } catch (...) { return 0; }
}

// ─── Constructor ─────────────────────────────────────────────────────────────
BinanceFeed::BinanceFeed(const Config& cfg)
    : cfg_(cfg)
    , ssl_ctx_(ssl::context::tlsv12_client)
{
    ssl_ctx_.set_verify_mode(ssl::verify_peer);
    ssl_ctx_.set_default_verify_paths();

    // Build hash ring
    hash_ring_.build(cfg_.shards.count);

    // Create / attach per-shard ring buffers
    const size_t ring_bytes = RingBuffer::required_bytes(cfg_.shards.ring_capacity);
    shard_writers_.reserve(cfg_.shards.count);
    for (uint32_t i = 0; i < cfg_.shards.count; ++i) {
        auto seg = std::make_unique<ShmSegment>(
            ShmSegment::create(seg_ingress_to_shard(i), ring_bytes));
        seg->mlock_pages();
        RingBuffer ring = RingBuffer::create(seg->ptr(), cfg_.shards.ring_capacity,
                                              cfg_.consumers.initial_credits);
        shard_writers_.push_back(ShardWriter{std::move(seg), std::move(ring), i});
    }

    // Create per-symbol sequence trackers
    for (const auto& sym_str : cfg_.ingress.symbols) {
        Symbol sym(sym_str);
        auto tracker = std::make_unique<SymbolSequenceTracker>(
            sym,
            [this](const Symbol& s){ request_snapshot(s); }
        );
        trackers_[sym_str] = std::move(tracker);
    }
}

BinanceFeed::~BinanceFeed() {
    stop();
}

void BinanceFeed::start() {
    running_.store(true);
    stop_requested_.store(false);
    feed_thread_ = std::thread([this]{ run_feed_loop(); });
}

void BinanceFeed::stop() {
    stop_requested_.store(true);
    ioc_.stop();
    if (feed_thread_.joinable()) feed_thread_.join();
    running_.store(false);
}

// ─── Main feed loop with reconnection ─────────────────────────────────────────
void BinanceFeed::run_feed_loop() {
    while (!stop_requested_.load()) {
        try {
            do_connect();
        } catch (const std::exception& ex) {
            LOG_WARN("Feed disconnected: %s – reconnecting in %dms",
                     ex.what(), cfg_.ingress.reconnect_delay_ms);
            ++stats_.reconnects;
        }
        if (!stop_requested_.load())
            std::this_thread::sleep_for(
                std::chrono::milliseconds(cfg_.ingress.reconnect_delay_ms));
    }
    running_.store(false);
}

// ─── Establish WebSocket connection and stream messages ───────────────────────
void BinanceFeed::do_connect() {
    ioc_.restart();

    tcp::resolver resolver{ioc_};
    auto results = resolver.resolve(cfg_.ingress.ws_host, cfg_.ingress.ws_port);

    // Combine all symbols into a single combined stream URL
    // e.g. /stream?streams=btcusdt@depth/ethusdt@depth
    std::string streams;
    for (size_t i = 0; i < cfg_.ingress.symbols.size(); ++i) {
        if (i) streams += '/';
        // Binance requires lowercase symbols
        std::string sym = cfg_.ingress.symbols[i];
        std::transform(sym.begin(), sym.end(), sym.begin(), ::tolower);
        streams += sym + "@depth";
    }
    const std::string target = "/stream?streams=" + streams;

    using WsStream = websocket::stream<ssl::stream<tcp::socket>>;
    WsStream ws{ioc_, ssl_ctx_};

    // TCP connect
    auto ep = net::connect(beast::get_lowest_layer(ws), results);

    // TLS handshake
    if (!SSL_set_tlsext_host_name(ws.next_layer().native_handle(),
                                   cfg_.ingress.ws_host.c_str()))
        throw std::runtime_error("SSL_set_tlsext_host_name failed");
    ws.next_layer().handshake(ssl::stream_base::client);

    // WebSocket handshake
    ws.set_option(websocket::stream_base::decorator([](websocket::request_type& req){
        req.set(beast::http::field::user_agent, "mktdata-ingress/1.0");
    }));
    ws.handshake(cfg_.ingress.ws_host + ":" + cfg_.ingress.ws_port, target);

    LOG_INFO("Connected to Binance combined stream (%zu symbols)",
             cfg_.ingress.symbols.size());

    beast::flat_buffer buf;
    buf.reserve(65536);

    while (!stop_requested_.load()) {
        ws.read(buf);
        // t_ingress is stamped HERE – immediately after the blocking read
        // returns, before any parsing.  This is the definition of t_ingress
        // described in WIRE_FORMAT.md.
        MDFO_STAMP_INGRESS(t_ingress);
        std::string_view msg{static_cast<const char*>(buf.data().data()),
                             buf.data().size()};
        on_message(msg, t_ingress);
        buf.consume(buf.size());
    }

    beast::error_code ec;
    ws.close(websocket::close_code::normal, ec);
}

// ─── Message dispatch ─────────────────────────────────────────────────────────
void BinanceFeed::on_message(std::string_view raw_json, uint64_t ingress_ts) {
    ++stats_.msgs_received;

    L2Diff diff{};
    diff.ingress_ts_ns = ingress_ts;  // set before parse; not overwritten afterwards

    if (!parse_depth_update(raw_json, diff)) return;

    std::string sym_str(diff.symbol.view());
    auto it = trackers_.find(sym_str);
    if (it == trackers_.end()) return;

    it->second->on_diff(diff, [this, &diff](const L2Diff& ready_diff){
        route_to_shard(ready_diff);
    });
}

// ─── Parse combined-stream depthUpdate event ─────────────────────────────────
// Input format:
// {"stream":"btcusdt@depth","data":{"e":"depthUpdate","E":1234567,"s":"BTCUSDT",
//  "U":100,"u":110,"b":[["50000.00","1.5"]],"a":[["50001.00","2.0"]]}}
bool BinanceFeed::parse_depth_update(std::string_view raw, L2Diff& out) {
    try {
        auto doc = json::parse(raw);
        if (!doc.contains("data")) return false;
        const auto& data = doc["data"];
        if (!data.contains("e") || data["e"] != "depthUpdate") return false;

        // Symbol
        std::string sym_str = data.value("s", "");
        if (sym_str.empty()) return false;
        out.symbol = Symbol(sym_str);

        // Timestamps
        out.exchange_ts_ns    = static_cast<uint64_t>(data.value("E", 0LL)) * 1'000'000ULL;
        out.first_update_id   = data.value("U", uint64_t(0));
        out.last_update_id    = data.value("u", uint64_t(0));

        // Bids
        out.num_bids = 0;
        for (const auto& lvl : data.value("b", json::array())) {
            if (out.num_bids >= MAX_LEVELS) break;
            out.bids[out.num_bids++] = {
                str_to_fixed(lvl[0].get<std::string>()),
                str_to_fixed(lvl[1].get<std::string>())
            };
        }
        // Asks
        out.num_asks = 0;
        for (const auto& lvl : data.value("a", json::array())) {
            if (out.num_asks >= MAX_LEVELS) break;
            out.asks[out.num_asks++] = {
                str_to_fixed(lvl[0].get<std::string>()),
                str_to_fixed(lvl[1].get<std::string>())
            };
        }
        return true;
    } catch (const std::exception& ex) {
        LOG_DEBUG("JSON parse error: %s", ex.what());
        return false;
    }
}

// ─── Route parsed diff to the correct shard ring buffer ───────────────────────
void BinanceFeed::route_to_shard(const L2Diff& diff) {
    uint32_t shard_id = hrw_shard(diff.symbol, cfg_.shards.count);
    write_to_shard(shard_id, diff, MsgType::L2_DIFF);
    ++stats_.msgs_routed;
}

void BinanceFeed::write_to_shard(uint32_t shard_id, const L2Diff& diff, MsgType type) {
    auto& writer = shard_writers_[shard_id];
    RingSlot* slot = writer.ring.try_claim();
    if (!slot) {
        ++stats_.msgs_dropped;
        LOG_DEBUG("Ring full on shard %u – dropping %.*s",
                  shard_id, (int)SYMBOL_LEN, diff.symbol.data);
        return;
    }
    slot->header.type          = type;
    slot->header.shard_id      = static_cast<uint8_t>(shard_id);
    slot->header.flags         = 0;
    slot->header.frag_count    = 1;
    slot->header.payload_bytes = sizeof(L2Diff);
    slot->header.ingress_ts_ns = diff.ingress_ts_ns;  // preserve t_ingress from WebSocket recv
    std::memcpy(slot->payload, &diff, sizeof(L2Diff));
    writer.ring.commit_write(slot);
}

// ─── Snapshot recovery ────────────────────────────────────────────────────────
void BinanceFeed::request_snapshot(const Symbol& sym) {
    // Dispatch to a snapshot-fetcher thread to avoid blocking the feed loop.
    // In production, use a dedicated thread pool.
    std::thread([this, sym]{ fetch_and_apply_snapshot(sym); }).detach();
}

void BinanceFeed::fetch_and_apply_snapshot(const Symbol& sym) {
    try {
        ioc_.restart();
        tcp::resolver resolver{ioc_};
        auto results = resolver.resolve(cfg_.ingress.rest_host, cfg_.ingress.rest_port);

        ssl::stream<tcp::socket> stream{ioc_, ssl_ctx_};
        net::connect(stream.next_layer(), results);
        if (!SSL_set_tlsext_host_name(stream.native_handle(),
                                       cfg_.ingress.rest_host.c_str()))
            throw std::runtime_error("SSL_set_tlsext_host_name failed");
        stream.handshake(ssl::stream_base::client);

        // HTTP GET /api/v3/depth?symbol=BTCUSDT&limit=1000
        std::string sym_upper(sym.view());
        std::transform(sym_upper.begin(), sym_upper.end(), sym_upper.begin(), ::toupper);
        const std::string target = "/api/v3/depth?symbol=" + sym_upper
                                 + "&limit=" + std::to_string(cfg_.ingress.snapshot_depth_limit);

        beast::http::request<beast::http::empty_body> req{beast::http::verb::get, target, 11};
        req.set(beast::http::field::host, cfg_.ingress.rest_host);
        req.set(beast::http::field::user_agent, "mktdata-ingress/1.0");
        beast::http::write(stream, req);

        beast::flat_buffer buf;
        beast::http::response<beast::http::string_body> res;
        beast::http::read(stream, buf, res);

        if (res.result() != beast::http::status::ok) {
            LOG_WARN("Snapshot HTTP %u for %.*s",
                     (unsigned)res.result_int(), (int)SYMBOL_LEN, sym.data);
            return;
        }

        // Parse response
        auto doc = json::parse(res.body());
        Snapshot snap{};
        snap.symbol          = sym;
        snap.last_update_id  = doc.value("lastUpdateId", uint64_t(0));
        snap.ingress_ts_ns   = wall_ns();  // REST response receipt time

        snap.num_bids = 0;
        for (const auto& lvl : doc.value("bids", json::array())) {
            if (snap.num_bids >= MAX_LEVELS) break;
            snap.bids[snap.num_bids++] = {
                str_to_fixed(lvl[0].get<std::string>()),
                str_to_fixed(lvl[1].get<std::string>())
            };
        }
        snap.num_asks = 0;
        for (const auto& lvl : doc.value("asks", json::array())) {
            if (snap.num_asks >= MAX_LEVELS) break;
            snap.asks[snap.num_asks++] = {
                str_to_fixed(lvl[0].get<std::string>()),
                str_to_fixed(lvl[1].get<std::string>())
            };
        }

        ++stats_.snapshots_fetched;
        LOG_INFO("Snapshot fetched for %.*s lastUpdateId=%lu",
                 (int)SYMBOL_LEN, sym.data,
                 (unsigned long)snap.last_update_id);

        // Forward snapshot to the shard via the ring buffer
        std::string sym_str(sym.view());
        auto it = trackers_.find(sym_str);
        if (it != trackers_.end()) {
            it->second->on_snapshot(snap, [this, &snap](const L2Diff& ready_diff){
                route_to_shard(ready_diff);
            });
        }

        // Also write the snapshot itself so the shard can reset its order book
        L2Diff snap_as_diff{};
        snap_as_diff.symbol           = sym;
        snap_as_diff.last_update_id   = snap.last_update_id;
        snap_as_diff.ingress_ts_ns    = snap.ingress_ts_ns;
        snap_as_diff.num_bids         = snap.num_bids;
        snap_as_diff.num_asks         = snap.num_asks;
        std::memcpy(snap_as_diff.bids, snap.bids, sizeof(PriceLevel) * snap.num_bids);
        std::memcpy(snap_as_diff.asks, snap.asks, sizeof(PriceLevel) * snap.num_asks);
        uint32_t shard_id = hrw_shard(sym, cfg_.shards.count);
        write_to_shard(shard_id, snap_as_diff, MsgType::SNAPSHOT);

    } catch (const std::exception& ex) {
        LOG_ERROR("Snapshot fetch failed for %.*s: %s",
                  (int)SYMBOL_LEN, sym.data, ex.what());
    }
}

} // namespace mktdata
