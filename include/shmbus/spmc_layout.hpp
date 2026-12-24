#pragma once
#include "config.hpp"
#include "framing.hpp"
#include <sys/types.h>
#include <atomic>
#include <cassert>
#include <cstdint>

namespace shmbus{
/*Due to design choice enum no longer required
enum class ConsumerMode : uint32_t{
    Reliable,
    BestEffort
};
*/

/*
enum class SlotState : uint32_t{
    Free,
    Initializing,
    Active
};
abandoned idea, using bitmasks instead
*/

struct alignas(CACHE_LINE_SIZE) ConsumerSlot{
    //std::atomic<SlotState> state;
    //std::atomic<ConsumerMode> mode;
    std::atomic<pid_t> pid;
    std::atomic<uint64_t> read_pos;
    std::atomic<uint64_t> overrun_count;
};

struct alignas(CACHE_LINE_SIZE) SpmcHeader{
    alignas(CACHE_LINE_SIZE) std::atomic<uint64_t> write_pos;
    std::atomic<uint64_t> claim_pos;
    
    alignas(CACHE_LINE_SIZE) std::atomic<uint16_t> reliable_active_mask; //bitmask1
    ConsumerSlot consumers[MAX_CONSUMERS];
    std::atomic<uint16_t> claimed_mask;//bitmask2 may change the struct layout later to optimise
    uint64_t magic;
    uint64_t capacity;
    uint8_t max_consumers;
    uint8_t version;
    std::atomic<uint8_t> ready;

    explicit SpmcHeader(uint64_t capacity_): write_pos{0}, claim_pos{0},reliable_active_mask{0}, 
             consumers{}, claimed_mask{0},magic{SHM_MAGIC}, 
           capacity{capacity_}, max_consumers{MAX_CONSUMERS},
           version{SHM_VERSION}, ready{0}{
                
        static_assert(sizeof(ConsumerSlot)==CACHE_LINE_SIZE);
        static_assert(sizeof(SpmcHeader) % FRAME_ALIGNMENT == 0);
        //static_assert(std::atomic<SlotState>::is_always_lock_free);
        //static_assert(std::atomic<ConsumerMode>::is_always_lock_free);
        static_assert(std::atomic<pid_t>::is_always_lock_free);
    }
};
    
}
