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
//    std::atomic<uint64_t> overrun_count;
    //std::atomic<uint64_t> generation;//to resolve the aba problem we need generation
    std::atomic<uint64_t> state;
};


constexpr uint64_t STATE_MASK = 3ULL;
constexpr uint64_t STATE_IDLE = 0ULL;
constexpr uint64_t STATE_ACTIVE = 1ULL;
constexpr uint64_t STATE_DETACHING = 2ULL;

constexpr uint64_t make_state(uint64_t epoch, uint64_t st) noexcept{
    return (epoch << 2) | st;
}

struct alignas(CACHE_LINE_SIZE) SpmcHeader{
    alignas(CACHE_LINE_SIZE) std::atomic<uint64_t> write_pos;
    std::atomic<uint64_t> claim_pos;
    //std::atomic<uint64_t> reaped_count;//false sharing

    alignas(CACHE_LINE_SIZE) std::atomic<uint16_t> reliable_active_mask; //bitmask1
    ConsumerSlot consumers[MAX_CONSUMERS];
    //alignas(CACHE_LINE_SIZE) std::atomic<uint16_t> claimed_mask;//bitmask2 may change the struct layout later to optimise
    alignas(CACHE_LINE_SIZE) std::atomic<uint64_t> claimed_word;//changed from the claimed_mask due to ABA problem with the state machine,epochs and the CAS 
    std::atomic<uint64_t> reaped_count;
    uint64_t magic;
    uint64_t capacity;
    uint8_t version;
    std::atomic<uint8_t> ready;

    explicit SpmcHeader(uint64_t capacity_): write_pos{0}, claim_pos{0},reliable_active_mask{0}, 
             consumers{}, claimed_word{0},magic{SHM_MAGIC}, 
           capacity{capacity_},
           version{SHM_VERSION}, ready{0}{
                
        static_assert(sizeof(ConsumerSlot)==CACHE_LINE_SIZE);
        static_assert(sizeof(SpmcHeader) % FRAME_ALIGNMENT == 0);
        //static_assert(std::atomic<SlotState>::is_always_lock_free);
        //static_assert(std::atomic<ConsumerMode>::is_always_lock_free);
        static_assert(std::atomic<pid_t>::is_always_lock_free);
    }
};

namespace detail{
    inline void finish_teardown(SpmcHeader* hdr, int idx, uint64_t epoch) noexcept{
        const uint16_t bit = static_cast<uint16_t>(~(1u<<idx));
        hdr->reliable_active_mask.fetch_and(bit);
        hdr->consumers[idx].pid.store(0);
        hdr->consumers[idx].state.store(make_state(epoch+1, STATE_IDLE));
        hdr->claimed_word.fetch_and(~(1ULL << idx));
    }
}
}
