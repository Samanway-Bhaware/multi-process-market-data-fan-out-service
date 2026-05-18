// ─── Unit tests: lock-free SPSC ring buffer ───────────────────────────────────
#include <gtest/gtest.h>
#include <thread>
#include <vector>
#include <numeric>
#include <atomic>
#include <sys/mman.h>

#include "shm/ring_buffer.hpp"
#include "common/types.hpp"

using namespace mktdata;

// ── Helpers ──────────────────────────────────────────────────────────────────
static void* alloc_shm(size_t sz) {
    void* p = mmap(nullptr, sz, PROT_READ | PROT_WRITE,
                   MAP_SHARED | MAP_ANONYMOUS, -1, 0);
    EXPECT_NE(p, MAP_FAILED);
    return p;
}
static void free_shm(void* p, size_t sz) { munmap(p, sz); }

struct TestMsg {
    uint64_t seq;
    uint32_t shard_id;
    uint32_t _pad;
    char     payload[SLOT_DATA_SIZE - 16];
};
static_assert(sizeof(TestMsg) <= SLOT_DATA_SIZE);

// ── Test: single-threaded push/pop ───────────────────────────────────────────
TEST(RingBuffer, SingleThreadedPushPop) {
    constexpr size_t CAP = 16;
    size_t sz = RingBuffer::required_bytes(CAP);
    void* shm = alloc_shm(sz);

    RingBuffer rb = RingBuffer::create(shm, CAP);
    EXPECT_EQ(rb.capacity(), CAP);
    EXPECT_EQ(rb.fill_level(), 0u);

    // Push CAP messages
    for (uint64_t i = 0; i < CAP; ++i) {
        RingSlot* slot = rb.try_claim();
        ASSERT_NE(slot, nullptr) << "try_claim failed at i=" << i;
        slot->header.type          = MsgType::L2_DIFF;
        slot->header.payload_bytes = sizeof(uint64_t);
        std::memcpy(slot->payload, &i, sizeof(uint64_t));
        rb.commit_write(slot);
    }
    EXPECT_EQ(rb.fill_level(), CAP);

    // Ring is now full
    EXPECT_EQ(rb.try_claim(), nullptr);

    // Pop all messages
    uint64_t cursor = 0;
    for (uint64_t i = 0; i < CAP; ++i) {
        const RingSlot* slot = rb.try_peek(cursor);
        ASSERT_NE(slot, nullptr) << "try_peek failed at i=" << i;
        uint64_t val;
        std::memcpy(&val, slot->payload, sizeof(uint64_t));
        EXPECT_EQ(val, i);
        rb.commit_read(cursor++);
    }
    EXPECT_EQ(rb.fill_level(), 0u);

    free_shm(shm, sz);
}

// ── Test: SPSC producer/consumer on separate threads ─────────────────────────
TEST(RingBuffer, SPSCThroughput) {
    constexpr size_t CAP     = 4096;
    constexpr size_t N_MSGS  = 1'000'000;
    size_t sz = RingBuffer::required_bytes(CAP);
    void* shm = alloc_shm(sz);

    RingBuffer rb = RingBuffer::create(shm, CAP);

    std::atomic<uint64_t> produced{0}, consumed{0};
    bool done = false;

    std::thread producer([&](){
        for (uint64_t i = 0; i < N_MSGS; ++i) {
            RingSlot* slot;
            while ((slot = rb.try_claim()) == nullptr) spin_hint();
            std::memcpy(slot->payload, &i, sizeof(uint64_t));
            slot->header.payload_bytes = sizeof(uint64_t);
            rb.commit_write(slot);
            ++produced;
        }
    });

    std::thread consumer([&](){
        uint64_t cursor = 0;
        uint64_t prev = UINT64_MAX;
        while (consumed.load() < N_MSGS) {
            const RingSlot* slot = rb.try_peek(cursor);
            if (!slot) { spin_hint(); continue; }
            uint64_t val;
            std::memcpy(&val, slot->payload, sizeof(uint64_t));
            // Ordering check
            EXPECT_EQ(val, consumed.load());
            rb.commit_read(cursor++);
            ++consumed;
        }
    });

    producer.join();
    consumer.join();

    EXPECT_EQ(produced.load(), N_MSGS);
    EXPECT_EQ(consumed.load(), N_MSGS);
    EXPECT_EQ(rb.fill_level(), 0u);

    free_shm(shm, sz);
}

// ── Test: credit-based flow control ──────────────────────────────────────────
TEST(RingBuffer, CreditFlowControl) {
    constexpr size_t CAP     = 64;
    constexpr int64_t CREDITS = 4;
    size_t sz = RingBuffer::required_bytes(CAP);
    void* shm = alloc_shm(sz);

    RingBuffer rb = RingBuffer::create(shm, CAP, CREDITS);
    EXPECT_EQ(rb.credits_snapshot(), CREDITS);

    // Produce up to credit limit
    for (int64_t i = 0; i < CREDITS; ++i) {
        RingSlot* slot = rb.try_claim();
        ASSERT_NE(slot, nullptr);
        rb.commit_write(slot);
    }
    // Credits exhausted
    EXPECT_EQ(rb.credits_snapshot(), 0);
    EXPECT_EQ(rb.try_claim(), nullptr);

    // Consumer reads 2 slots → credits refilled
    uint64_t cursor = 0;
    for (int i = 0; i < 2; ++i) {
        ASSERT_NE(rb.try_peek(cursor), nullptr);
        rb.commit_read(cursor++);
    }
    EXPECT_EQ(rb.credits_snapshot(), 2);

    // Producer can write 2 more
    for (int i = 0; i < 2; ++i) {
        RingSlot* slot = rb.try_claim();
        ASSERT_NE(slot, nullptr);
        rb.commit_write(slot);
    }
    EXPECT_EQ(rb.credits_snapshot(), 0);

    free_shm(shm, sz);
}

// ── Test: ring wrap-around ordering ──────────────────────────────────────────
TEST(RingBuffer, WrapAround) {
    constexpr size_t CAP = 8;
    size_t sz = RingBuffer::required_bytes(CAP);
    void* shm = alloc_shm(sz);
    RingBuffer rb = RingBuffer::create(shm, CAP);

    uint64_t cursor = 0;
    for (uint64_t round = 0; round < 8; ++round) {
        for (uint64_t i = 0; i < CAP; ++i) {
            RingSlot* s = rb.try_claim();
            ASSERT_NE(s, nullptr);
            uint64_t val = round * CAP + i;
            std::memcpy(s->payload, &val, sizeof(val));
            rb.commit_write(s);
        }
        for (uint64_t i = 0; i < CAP; ++i) {
            const RingSlot* s = rb.try_peek(cursor);
            ASSERT_NE(s, nullptr);
            uint64_t val;
            std::memcpy(&val, s->payload, sizeof(val));
            EXPECT_EQ(val, round * CAP + i);
            rb.commit_read(cursor++);
        }
    }
    free_shm(shm, sz);
}
