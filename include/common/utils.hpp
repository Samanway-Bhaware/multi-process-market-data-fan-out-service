#pragma once
#include <cstdint>
#include <cstdio>
#include <ctime>
#include <string_view>
#include <pthread.h>
#include <sched.h>

namespace mktdata {

// ─── Monotonic clock (CLOCK_MONOTONIC_RAW on Linux) ─────────────────────────
inline uint64_t now_ns() noexcept {
    struct timespec ts{};
#ifdef __linux__
    clock_gettime(CLOCK_MONOTONIC_RAW, &ts);
#else
    clock_gettime(CLOCK_MONOTONIC, &ts);
#endif
    return static_cast<uint64_t>(ts.tv_sec) * 1'000'000'000ULL
         + static_cast<uint64_t>(ts.tv_nsec);
}

inline uint64_t wall_ns() noexcept {
    struct timespec ts{};
    clock_gettime(CLOCK_REALTIME, &ts);
    return static_cast<uint64_t>(ts.tv_sec) * 1'000'000'000ULL
         + static_cast<uint64_t>(ts.tv_nsec);
}

// ─── Minimal structured logger ───────────────────────────────────────────────
enum class LogLevel { DEBUG, INFO, WARN, ERROR };
static LogLevel g_log_level = LogLevel::INFO;

inline void set_log_level(LogLevel lvl) noexcept { g_log_level = lvl; }

inline const char* level_str(LogLevel lvl) noexcept {
    switch (lvl) {
        case LogLevel::DEBUG: return "DBG";
        case LogLevel::INFO:  return "INF";
        case LogLevel::WARN:  return "WRN";
        case LogLevel::ERROR: return "ERR";
    }
    return "???";
}

template<typename... Args>
inline void log(LogLevel lvl, std::string_view fmt, Args&&... args) noexcept {
    if (lvl < g_log_level) return;
    uint64_t ns = wall_ns();
    uint64_t sec  = ns / 1'000'000'000ULL;
    uint32_t ms   = (ns % 1'000'000'000ULL) / 1'000'000ULL;
    char buf[512];
    int n = snprintf(buf, sizeof(buf) - 64, "[%lu.%03u][%s] ",
                     (unsigned long)sec, ms, level_str(lvl));
    snprintf(buf + n, sizeof(buf) - n, std::string(fmt).c_str(),
             std::forward<Args>(args)...);
    fputs(buf, stderr);
    fputc('\n', stderr);
}

#define LOG_DEBUG(...) mktdata::log(mktdata::LogLevel::DEBUG, __VA_ARGS__)
#define LOG_INFO(...)  mktdata::log(mktdata::LogLevel::INFO,  __VA_ARGS__)
#define LOG_WARN(...)  mktdata::log(mktdata::LogLevel::WARN,  __VA_ARGS__)
#define LOG_ERROR(...) mktdata::log(mktdata::LogLevel::ERROR, __VA_ARGS__)

// ─── CPU affinity ────────────────────────────────────────────────────────────
inline bool pin_thread_to_cpu(int cpu) noexcept {
#ifdef __linux__
    cpu_set_t cs;
    CPU_ZERO(&cs);
    CPU_SET(cpu, &cs);
    return pthread_setaffinity_np(pthread_self(), sizeof(cs), &cs) == 0;
#else
    (void)cpu;
    return false;   // macOS doesn't support per-thread CPU pinning
#endif
}

// ─── Power-of-2 helpers ──────────────────────────────────────────────────────
inline constexpr bool is_pow2(uint64_t v) noexcept {
    return v && !(v & (v - 1));
}

inline constexpr size_t round_up_pow2(size_t v, size_t align) noexcept {
    return (v + align - 1) & ~(align - 1);
}

// ─── Spin-wait hint ──────────────────────────────────────────────────────────
inline void spin_hint() noexcept {
#if defined(__x86_64__) || defined(__i386__)
    __asm__ volatile("pause" ::: "memory");
#elif defined(__aarch64__)
    __asm__ volatile("yield" ::: "memory");
#else
    __asm__ volatile("" ::: "memory");
#endif
}

} // namespace mktdata

// ─── Timestamp macros ─────────────────────────────────────────────────────────
//
// MDFO_STAMP_INGRESS(var)
//   Declares uint64_t `var` and captures the current wall-clock nanoseconds.
//   Must be placed immediately after the WebSocket ws.read() call returns,
//   before any JSON parsing.  The value is written into MsgHeader.ingress_ts_ns
//   and L2Diff.ingress_ts_ns so it travels with the message through the ring.
//   Uses wall_ns() (CLOCK_REALTIME) so the timestamp can be compared against
//   exchange timestamps (which are also wall-clock).
//
// MDFO_STAMP_EGRESS(var)
//   Declares uint64_t `var` and captures wall_ns() (CLOCK_REALTIME).
//   Must be placed immediately after RingBuffer::try_peek() returns a non-null
//   pointer – i.e., the moment the sequence-check passes and the slot is
//   visible to this consumer.
//   Latency = t_egress - slot->header.ingress_ts_ns
//   Both macros use CLOCK_REALTIME so the subtraction yields a valid interval
//   on any single host.  (CLOCK_MONOTONIC has a different epoch — boot time —
//   and cannot be directly subtracted from a CLOCK_REALTIME value.)
//   See WIRE_FORMAT.md for the precise definition.
//
// Both macros are side-effect-free except for the variable declaration.

#define MDFO_STAMP_INGRESS(var) \
    uint64_t var = ::mktdata::wall_ns()

#define MDFO_STAMP_EGRESS(var) \
    uint64_t var = ::mktdata::wall_ns()
