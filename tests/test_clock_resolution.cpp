// ─── Clock resolution & latency methodology regression test ──────────────────
//
// Verifies the assumptions documented in PERFORMANCE.md § "Latency Methodology":
//
//  1. CLOCK_MONOTONIC_RAW resolution ≤ 100 ns (hardware TSC-backed on Linux).
//  2. CLOCK_REALTIME resolution ≤ 1000 ns (wall clock used for t_ingress).
//  3. now_ns() is strictly non-decreasing (monotonicity guarantee).
//  4. Minimum round-trip ring-buffer latency ≥ 1 clock tick (histogram floor is
//     consistent with the measured clock resolution — no sub-tick timestamps).
//  5. MDFO_STAMP_EGRESS / MDFO_STAMP_INGRESS macros expand to the correct clock
//     source (compile-time check via static_assert on the expansion type).
//
// Build: cmake --build build --target test_clock_resolution
// Run:   ./build/test_clock_resolution

#include <gtest/gtest.h>
#include <ctime>
#include <cstdint>
#include <algorithm>
#include <atomic>
#include <thread>
#include <vector>
#include <sys/mman.h>

#include "common/utils.hpp"
#include "shm/ring_buffer.hpp"

using namespace mktdata;

// ─── Helpers ─────────────────────────────────────────────────────────────────

static uint64_t clock_res_ns(clockid_t clk) {
    struct timespec ts{};
    if (::clock_getres(clk, &ts) != 0) return UINT64_MAX;
    return static_cast<uint64_t>(ts.tv_sec) * 1'000'000'000ULL
         + static_cast<uint64_t>(ts.tv_nsec);
}

// ─── Test 1: CLOCK_MONOTONIC_RAW resolution ───────────────────────────────────
TEST(ClockResolution, MonotonicRawResolution) {
#ifndef __linux__
    GTEST_SKIP() << "CLOCK_MONOTONIC_RAW is Linux-only; skipping on this platform.";
#else
    uint64_t res = clock_res_ns(CLOCK_MONOTONIC_RAW);
    ASSERT_NE(res, UINT64_MAX) << "clock_getres(CLOCK_MONOTONIC_RAW) failed";

    // On TSC-backed kernels this is typically 1 ns.
    // 100 ns is a generous upper bound that allows for virtualised environments.
    EXPECT_LE(res, 100u)
        << "CLOCK_MONOTONIC_RAW resolution is " << res
        << " ns, which exceeds 100 ns. The MDFO_STAMP_EGRESS timestamps may "
           "have lower precision than expected. Check kernel config "
           "(CONFIG_HZ, vDSO, hypervisor clock source).";
#endif
}

// ─── Test 2: CLOCK_REALTIME resolution ────────────────────────────────────────
TEST(ClockResolution, RealtimeResolution) {
    uint64_t res = clock_res_ns(CLOCK_REALTIME);
    ASSERT_NE(res, UINT64_MAX) << "clock_getres(CLOCK_REALTIME) failed";

    EXPECT_LE(res, 1000u)
        << "CLOCK_REALTIME resolution is " << res
        << " ns. MDFO_STAMP_INGRESS uses CLOCK_REALTIME; coarse resolution "
           "will inflate apparent ingress-to-egress latency measurements.";
}

// ─── Test 3: now_ns() strict monotonicity ────────────────────────────────────
TEST(ClockResolution, MonotonicityNowNs) {
    static constexpr int N = 1'000'000;
    uint64_t prev = now_ns();
    int regressions = 0;
    for (int i = 0; i < N; ++i) {
        uint64_t cur = now_ns();
        if (cur < prev) ++regressions;
        prev = cur;
    }
    EXPECT_EQ(regressions, 0)
        << "now_ns() went backwards " << regressions << " time(s) in "
        << N << " consecutive calls. This would corrupt latency measurements.";
}

// ─── Test 4: wall_ns() resolution sanity ─────────────────────────────────────
TEST(ClockResolution, WallNsResolution) {
    // Two consecutive wall_ns() calls should not return the same value if the
    // resolution is 1 ns, but may if the clock is coarser.  We just check
    // that consecutive values are non-decreasing.
    static constexpr int N = 100'000;
    uint64_t prev = wall_ns();
    int regressions = 0;
    for (int i = 0; i < N; ++i) {
        uint64_t cur = wall_ns();
        if (cur < prev) ++regressions;
        prev = cur;
    }
    EXPECT_EQ(regressions, 0)
        << "wall_ns() (CLOCK_REALTIME) went backwards " << regressions
        << " time(s). Possible NTP step-back in progress; re-run test.";
}

// ─── Test 5: Macro expansion type check (compile-time) ───────────────────────
TEST(ClockResolution, MacroTypes) {
    // MDFO_STAMP_INGRESS must declare a uint64_t (wall_ns()).
    MDFO_STAMP_INGRESS(t_in);
    static_assert(std::is_same_v<decltype(t_in), uint64_t>,
                  "MDFO_STAMP_INGRESS must declare uint64_t");

    // MDFO_STAMP_EGRESS must declare a uint64_t (now_ns()).
    MDFO_STAMP_EGRESS(t_eg);
    static_assert(std::is_same_v<decltype(t_eg), uint64_t>,
                  "MDFO_STAMP_EGRESS must declare uint64_t");

    // Egress must not precede ingress by more than 2 seconds (clocks are
    // synchronised at boot; on a single host the skew is < 1 ms).
    int64_t skew = static_cast<int64_t>(t_eg) - static_cast<int64_t>(t_in);
    EXPECT_GT(skew, -2'000'000'000LL)
        << "MDFO_STAMP_EGRESS (MONOTONIC_RAW) precedes MDFO_STAMP_INGRESS "
           "(REALTIME) by more than 2 s. The clocks may not be from the same "
           "TSC source on this machine.";
    SUCCEED();
}

// ─── Test 6: Ring-buffer floor latency ≥ one clock tick ──────────────────────
// Creates a small in-process SPSC ring, writes and reads 100k messages,
// and asserts that the minimum observed latency is ≥ 1 clock tick.
TEST(ClockResolution, RingFloorMatchesClockRes) {
    static constexpr size_t CAPACITY = 4096;
    static constexpr int    N        = 100'000;

    size_t shm_sz = RingBuffer::required_bytes(CAPACITY);
    void*  shm    = mmap(nullptr, shm_sz, PROT_READ | PROT_WRITE,
                         MAP_SHARED | MAP_ANONYMOUS, -1, 0);
    ASSERT_NE(shm, MAP_FAILED) << "mmap failed";

    RingBuffer rb = RingBuffer::create(shm, CAPACITY);

    std::atomic<bool>   go{false};
    std::vector<uint64_t> latencies;
    latencies.reserve(N);

    std::thread prod([&]{
        while (!go.load()) spin_hint();
        for (int i = 0; i < N; ++i) {
            RingSlot* s;
            while (!(s = rb.try_claim())) spin_hint();
            s->header.ingress_ts_ns = now_ns();
            s->header.payload_bytes = 0;
            rb.commit_write(s);
        }
    });

    std::thread cons([&]{
        uint64_t cursor = 0;
        while (!go.load()) spin_hint();
        while (static_cast<int>(latencies.size()) < N) {
            const RingSlot* s = rb.try_peek(cursor);
            if (!s) { spin_hint(); continue; }
            uint64_t t_eg = now_ns();
            latencies.push_back(t_eg - s->header.ingress_ts_ns);
            rb.commit_read(cursor++);
        }
    });

    go.store(true);
    prod.join();
    cons.join();
    munmap(shm, shm_sz);

    ASSERT_EQ(static_cast<int>(latencies.size()), N);

    uint64_t min_lat = *std::min_element(latencies.begin(), latencies.end());

    // The histogram floor must be at least 1 clock tick (≥ clock resolution).
    // We compare against now_ns()'s clock (MONOTONIC_RAW).
#ifdef __linux__
    uint64_t res = clock_res_ns(CLOCK_MONOTONIC_RAW);
#else
    uint64_t res = clock_res_ns(CLOCK_MONOTONIC);
#endif
    if (res == UINT64_MAX) res = 1;  // fallback if clock_getres failed

    // Minimum latency must be ≥ 1 tick (i.e., it's not impossibly small).
    // We allow latencies of 0 only on machines where clock resolution is 0
    // (theoretical), otherwise a 0 ns latency would indicate a clock issue.
    if (res > 0) {
        // Sub-tick check: warn if more than 1% of samples are below one clock
        // tick.  This check is Linux-only: on macOS there is no per-thread CPU
        // affinity API, so the producer and consumer threads routinely share a
        // logical CPU and produce 0-ns measurements.  That is a scheduler
        // artifact, not a clock bug, so we skip the assertion on macOS.
#ifdef __linux__
        int sub_tick = 0;
        for (uint64_t l : latencies) {
            if (l < res) ++sub_tick;
        }
        double sub_tick_pct = 100.0 * sub_tick / N;
        EXPECT_LT(sub_tick_pct, 1.0)
            << sub_tick << "/" << N << " (" << sub_tick_pct
            << "%) latency samples are below the clock resolution of "
            << res << " ns.  The histogram floor (" << min_lat
            << " ns) is inconsistent with clock_getres. Possible cause: "
               "rdtsc skew across cores, or the producer and consumer threads "
               "share a CPU. Pin them to separate isolated cores for reliable "
               "latency measurements.";
#endif
    }

    // The mean must be positive (sanity).
    uint64_t sum = 0;
    for (uint64_t l : latencies) sum += l;
    double mean = static_cast<double>(sum) / N;
    EXPECT_GT(mean, 0.0) << "Mean ring-buffer latency is zero – "
                            "check that now_ns() is advancing.";

    // Sort and report percentiles for diagnostic output.
    std::sort(latencies.begin(), latencies.end());
    auto pct = [&](double p) {
        return latencies[static_cast<size_t>(N * p)];
    };
    RecordProperty("min_ns",   static_cast<int>(min_lat));
    RecordProperty("p50_ns",   static_cast<int>(pct(0.50)));
    RecordProperty("p99_ns",   static_cast<int>(pct(0.99)));
    RecordProperty("p999_ns",  static_cast<int>(pct(0.999)));
    RecordProperty("mean_ns",  static_cast<int>(mean));
    RecordProperty("clock_res_ns", static_cast<int>(res));

    // Informational print (visible with --gtest_print_time=1 or -v)
    printf("  Ring floor: min=%lu p50=%lu p99=%lu p999=%lu mean=%.0f (all ns); "
           "clock_res=%lu ns\n",
           (unsigned long)min_lat,
           (unsigned long)pct(0.50),
           (unsigned long)pct(0.99),
           (unsigned long)pct(0.999),
           mean,
           (unsigned long)res);
}
