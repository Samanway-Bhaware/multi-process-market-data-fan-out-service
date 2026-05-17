#pragma once
// ─── POSIX Shared-Memory lifecycle management ────────────────────────────────
//
// Naming convention:
//   Ingress → shard N:           /mktdata_i2s_{N}
//   Shard N → consumer M:        /mktdata_s{N}_c{M}
//   Control plane block:         /mktdata_ctrl
//
// Each segment is created by its *producer* and destroyed by the control plane.

#include <cstdint>
#include <cstddef>
#include <stdexcept>
#include <string>
#include <fcntl.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <unistd.h>
#include "common/utils.hpp"

namespace mktdata {

// ─── Single SHM mapping ───────────────────────────────────────────────────────
class ShmSegment {
public:
    // Create and size a new segment; truncates if already exists.
    static ShmSegment create(const std::string& name, size_t size) {
        int fd = ::shm_open(name.c_str(), O_CREAT | O_RDWR, 0666);
        if (fd < 0) throw_errno("shm_open(create)", name);
        if (::ftruncate(fd, static_cast<off_t>(size)) < 0) {
            ::close(fd);
            throw_errno("ftruncate", name);
        }
        void* ptr = ::mmap(nullptr, size, PROT_READ | PROT_WRITE,
                           MAP_SHARED, fd, 0);
        ::close(fd);   // fd no longer needed after mmap
        if (ptr == MAP_FAILED) throw_errno("mmap(create)", name);

#ifdef __linux__
        // Advise the kernel this is random-access, not sequential.
        ::madvise(ptr, size, MADV_RANDOM);
#endif
        return ShmSegment{name, ptr, size, true};
    }

    // Open an existing segment (read-write).
    static ShmSegment attach(const std::string& name, size_t size) {
        int fd = ::shm_open(name.c_str(), O_RDWR, 0666);
        if (fd < 0) throw_errno("shm_open(attach)", name);
        void* ptr = ::mmap(nullptr, size, PROT_READ | PROT_WRITE,
                           MAP_SHARED, fd, 0);
        ::close(fd);
        if (ptr == MAP_FAILED) throw_errno("mmap(attach)", name);
        return ShmSegment{name, ptr, size, false};
    }

    // Open read-only (for monitoring tools).
    static ShmSegment attach_ro(const std::string& name, size_t size) {
        int fd = ::shm_open(name.c_str(), O_RDONLY, 0666);
        if (fd < 0) throw_errno("shm_open(attach_ro)", name);
        void* ptr = ::mmap(nullptr, size, PROT_READ, MAP_SHARED, fd, 0);
        ::close(fd);
        if (ptr == MAP_FAILED) throw_errno("mmap(attach_ro)", name);
        return ShmSegment{name, ptr, size, false};
    }

    ShmSegment(ShmSegment&& o) noexcept
        : name_(std::move(o.name_)), ptr_(o.ptr_), size_(o.size_),
          owner_(o.owner_) {
        o.ptr_  = nullptr;
        o.size_ = 0;
    }
    ShmSegment& operator=(ShmSegment&&) = delete;
    ShmSegment(const ShmSegment&)       = delete;
    ShmSegment& operator=(const ShmSegment&) = delete;

    ~ShmSegment() {
        if (ptr_) {
            ::munmap(ptr_, size_);
            if (owner_) ::shm_unlink(name_.c_str());
        }
    }

    void*       ptr()  const noexcept { return ptr_;  }
    size_t      size() const noexcept { return size_; }
    std::string name() const noexcept { return name_; }

    // Transfer ownership (segment won't be unlinked on destruction).
    void release_ownership() noexcept { owner_ = false; }

    // Lock pages into RAM (prevents swapping on hot path).
    void mlock_pages() const noexcept {
#ifdef __linux__
        ::mlock(ptr_, size_);
#endif
    }

private:
    ShmSegment(std::string name, void* ptr, size_t size, bool owner)
        : name_(std::move(name)), ptr_(ptr), size_(size), owner_(owner) {}

    [[noreturn]] static void throw_errno(const char* op, const std::string& name) {
        char buf[256];
        snprintf(buf, sizeof(buf), "%s on '%s' failed: errno=%d",
                 op, name.c_str(), errno);
        throw std::runtime_error(buf);
    }

    std::string name_;
    void*       ptr_{nullptr};
    size_t      size_{0};
    bool        owner_{false};
};

// ─── Naming helpers ───────────────────────────────────────────────────────────
inline std::string seg_ingress_to_shard(uint32_t shard_id) {
    return "/mktdata_i2s_" + std::to_string(shard_id);
}
inline std::string seg_shard_to_consumer(uint32_t shard_id, uint32_t consumer_id) {
    return "/mktdata_s" + std::to_string(shard_id)
         + "_c" + std::to_string(consumer_id);
}
inline std::string seg_control() {
    return "/mktdata_ctrl";
}

// ─── Cleanup utility ─────────────────────────────────────────────────────────
inline void unlink_all_segments(uint32_t num_shards, uint32_t max_consumers) {
    for (uint32_t s = 0; s < num_shards; ++s) {
        ::shm_unlink(seg_ingress_to_shard(s).c_str());
        for (uint32_t c = 0; c < max_consumers; ++c)
            ::shm_unlink(seg_shard_to_consumer(s, c).c_str());
    }
    ::shm_unlink(seg_control().c_str());
}

} // namespace mktdata
