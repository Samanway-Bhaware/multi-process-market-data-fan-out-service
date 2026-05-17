// ─── Throughput & latency benchmark ──────────────────────────────────────────
//
// Measures:
//   1. Ring-buffer write + read throughput (single-process SPSC).
//   2. Per-message ingress-to-egress latency distribution.
//   3. Hash throughput (hrw_shard calls/sec).
//
// Build: cmake --build build --target bench_throughput
// Run:   ./build/bin/bench_throughput [num_messages] [ring_capacity]

#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <atomic>
#include <thread>
#include <vector>
#include <numeric>
#include <algorithm>
#include <chrono>
#include <sys/mman.h>

#include "shm/ring_buffer.hpp"
#include "hash/consistent_hash.hpp"
#include "common/utils.hpp"

using namespace mktdata;
using namespace std::chrono;

// ─── Utilities ───────────────────────────────────────────────────────────────
static void* alloc_anon(size_t sz) {
    void* p = mmap(nullptr, sz, PROT_READ | PROT_WRITE,
                   MAP_SHARED | MAP_ANONYMOUS, -1, 0);
    if (p == MAP_FAILED) { perror("mmap"); std::exit(1); }
    return p;
}

struct LatHist {
    static constexpr size_t BINS = 65536;   // 0–65535 µs
    uint64_t b[BINS]{};
    uint64_t n{0}, sum{0};

    void record(uint64_t ns) {
        uint64_t us = ns / 1000;
        b[std::min(us, (uint64_t)BINS-1)]++;
        sum += ns; ++n;
    }
    uint64_t pct_us(double p) const {
        uint64_t t = (uint64_t)(n * p), acc = 0;
        for (size_t i = 0; i < BINS; ++i) {
            acc += b[i];
            if (acc >= t) return i;
        }
        return BINS - 1;
    }
    double mean_us() const { return n ? (double)sum / n / 1e3 : 0; }
};

// ─── Benchmark 1: ring buffer SPSC throughput ────────────────────────────────
static void bench_ring_throughput(uint64_t N, size_t capacity) {
    printf("\n=== Ring Buffer SPSC Throughput (%zu-slot ring) ===\n", capacity);

    size_t sz = RingBuffer::required_bytes(capacity);
    void* shm = alloc_anon(sz);
    RingBuffer rb = RingBuffer::create(shm, capacity);

    std::atomic<bool>   start{false};
    std::atomic<uint64_t> produced{0}, consumed{0};
    LatHist lat;
    bool lat_done = false;

    std::thread prod([&]{
        while (!start.load()) spin_hint();
        for (uint64_t i = 0; i < N; ++i) {
            RingSlot* s;
            while (!(s = rb.try_claim())) spin_hint();
            s->header.ingress_ts_ns = now_ns();
            std::memcpy(s->payload, &i, sizeof(i));
            s->header.payload_bytes = sizeof(i);
            rb.commit_write(s);
            ++produced;
        }
    });

    std::thread cons([&]{
        uint64_t cursor = 0;
        while (!start.load()) spin_hint();
        while (consumed.load() < N) {
            const RingSlot* s = rb.try_peek(cursor);
            if (!s) { spin_hint(); continue; }
            uint64_t now = now_ns();
            if (!lat_done) lat.record(now - s->header.ingress_ts_ns);
            rb.commit_read(cursor++);
            ++consumed;
            if (consumed.load() == N / 2) lat_done = true;
        }
    });

    auto t0 = high_resolution_clock::now();
    start.store(true);
    prod.join();
    cons.join();
    auto t1 = high_resolution_clock::now();

    double elapsed_s = duration_cast<nanoseconds>(t1 - t0).count() / 1e9;
    double tput = N / elapsed_s / 1e6;

    printf("  Messages   : %lu\n", (unsigned long)N);
    printf("  Elapsed    : %.3f s\n", elapsed_s);
    printf("  Throughput : %.2f M msg/s\n", tput);
    printf("  Latency p50: %lu µs\n", (unsigned long)lat.pct_us(0.50));
    printf("  Latency p99: %lu µs\n", (unsigned long)lat.pct_us(0.99));
    printf("  Latency p99.9: %lu µs\n", (unsigned long)lat.pct_us(0.999));
    printf("  Latency mean: %.2f µs\n", lat.mean_us());

    munmap(shm, sz);
}

// ─── Benchmark 2: 8-shard ring fan-out (1 producer, 8 rings) ─────────────────
static void bench_fanout_throughput(uint64_t N, size_t capacity, int num_shards) {
    printf("\n=== %d-Shard Fan-out Throughput ===\n", num_shards);

    size_t sz = RingBuffer::required_bytes(capacity);
    std::vector<void*> shms(num_shards);
    std::vector<RingBuffer> rings;
    rings.reserve(num_shards);
    for (int i = 0; i < num_shards; ++i) {
        shms[i] = alloc_anon(sz);
        rings.push_back(RingBuffer::create(shms[i], capacity));
    }

    const std::string symbols[] = {
        "BTCUSDT","ETHUSDT","BNBUSDT","SOLUSDT",
        "XRPUSDT","ADAUSDT","DOGEUSDT","DOTUSDT"
    };

    std::atomic<uint64_t> total_written{0}, total_read{0};
    std::atomic<bool> start{false}, stop{false};

    // One producer thread
    std::thread prod([&]{
        while (!start.load()) spin_hint();
        uint64_t i = 0;
        while (i < N) {
            // Round-robin shards for this benchmark
            int shard = static_cast<int>(i % num_shards);
            RingSlot* s = rings[shard].try_claim();
            if (!s) { spin_hint(); continue; }
            s->header.ingress_ts_ns = now_ns();
            s->header.payload_bytes = sizeof(uint64_t);
            std::memcpy(s->payload, &i, sizeof(i));
            rings[shard].commit_write(s);
            ++total_written; ++i;
        }
    });

    // One consumer thread per shard
    std::vector<std::thread> consumers;
    consumers.reserve(num_shards);
    for (int shard = 0; shard < num_shards; ++shard) {
        consumers.emplace_back([&, shard]{
            uint64_t cursor = 0;
            while (!start.load()) spin_hint();
            while (!stop.load() || rings[shard].fill_level() > 0) {
                const RingSlot* s = rings[shard].try_peek(cursor);
                if (!s) { spin_hint(); continue; }
                rings[shard].commit_read(cursor++);
                ++total_read;
            }
        });
    }

    auto t0 = high_resolution_clock::now();
    start.store(true);
    prod.join();
    stop.store(true);
    for (auto& t : consumers) t.join();
    auto t1 = high_resolution_clock::now();

    double elapsed_s = duration_cast<nanoseconds>(t1 - t0).count() / 1e9;
    printf("  Written    : %lu msgs\n", (unsigned long)total_written.load());
    printf("  Read       : %lu msgs\n", (unsigned long)total_read.load());
    printf("  Throughput : %.2f M msg/s\n", total_written.load() / elapsed_s / 1e6);

    for (int i = 0; i < num_shards; ++i) munmap(shms[i], sz);
}

// ─── Benchmark 3: consistent-hash throughput ─────────────────────────────────
static void bench_hash_throughput(uint64_t N) {
    printf("\n=== HRW Consistent Hash Throughput ===\n");
    const uint32_t SHARDS = 8;
    Symbol sym("BTCUSDT");

    auto t0 = high_resolution_clock::now();
    volatile uint32_t sink = 0;
    for (uint64_t i = 0; i < N; ++i)
        sink ^= hrw_shard(sym, SHARDS);
    auto t1 = high_resolution_clock::now();
    (void)sink;

    double elapsed_s = duration_cast<nanoseconds>(t1 - t0).count() / 1e9;
    printf("  Hashes/sec : %.0f M/s\n", N / elapsed_s / 1e6);
    printf("  Ns/hash    : %.1f ns\n", elapsed_s / N * 1e9);
}

// ─── main ─────────────────────────────────────────────────────────────────────
int main(int argc, char* argv[]) {
    uint64_t N        = argc > 1 ? std::stoull(argv[1]) : 10'000'000;
    size_t   capacity = argc > 2 ? std::stoull(argv[2]) : 65536;

    printf("mktdata benchmark  N=%lu  ring_capacity=%zu\n",
           (unsigned long)N, capacity);

    bench_ring_throughput(N, capacity);
    bench_fanout_throughput(N, capacity, 8);
    bench_hash_throughput(100'000'000ULL);

    return 0;
}
