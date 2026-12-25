#pragma once

#include "config.hpp"
#include <atomic>
#include <cassert>
#include <cstddef>
#include <cstdint>

namespace shmbus{
struct BusHeader{
    uint64_t magic;
    uint32_t version;
    uint32_t capacity;
    std::atomic<uint32_t> ready;
    alignas(CACHE_LINE_SIZE) std::atomic<uint64_t> write_pos;
    alignas(CACHE_LINE_SIZE) std::atomic<uint64_t> read_pos;
    static_assert(std::atomic<uint64_t>::is_always_lock_free);
    static_assert(std::atomic<uint32_t>::is_always_lock_free);
    explicit BusHeader(uint32_t capacity__):
        magic{SHM_MAGIC}, version{SHM_VERSION}, capacity{capacity__}, ready{0}, write_pos{0},
        read_pos{0}
    {
    } 
};
static_assert(offsetof(BusHeader, read_pos) - offsetof(BusHeader, write_pos)
        >=CACHE_LINE_SIZE);
}
