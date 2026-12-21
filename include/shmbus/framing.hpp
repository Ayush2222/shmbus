#pragma once
#include <cassert>
#include "layout.hpp"

namespace shmbus{
constexpr uint16_t SHMBUS_PADDING_MSG = 0xFFFF;
constexpr std::size_t FRAME_ALIGNMENT = 16;

//16 byte alignment
struct alignas(FRAME_ALIGNMENT) MessageHeader{
    uint32_t length;//for payload
    uint16_t msg_type;//for type of msg to interpret the kind for the same length
    uint16_t flags;
    uint64_t seq;//increasing msg num.
};

static_assert(sizeof(MessageHeader) == FRAME_ALIGNMENT);
static_assert(std::is_trivially_copyable_v<MessageHeader>);
static_assert(sizeof(BusHeader) % FRAME_ALIGNMENT == 0);// for the alignment of the 0th byte of the slots_ region 

constexpr std::size_t align_up(std::size_t n){
    return ((n + (FRAME_ALIGNMENT - 1)) & ~(FRAME_ALIGNMENT-1));
}

constexpr std::size_t framed_size(std::size_t payload_len){
    return align_up(sizeof(MessageHeader) + payload_len);
}
}
