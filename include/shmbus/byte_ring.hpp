#pragma once

#include "shm_region.hpp"
#include "layout.hpp"
#include "framing.hpp"

//#include <memory.h>
#include <cstring>
#include <cstddef>
#include <atomic>
#include <stdexcept>
#include <cassert>
#include <thread>
#include <optional>
#include <span>

namespace shmbus{

        class ByteRingProducer{
            ShmRegion region_;
            BusHeader* header_;
            std::byte* data_;
            uint64_t capacity_; //optimization as indicated in the SPSC_Producer
            uint64_t mask_;
            uint64_t cached_read_pos_;
            uint64_t next_seq_;
            uint64_t pending_write_pos_; //
            bool has_reservation_;
            
            ByteRingProducer(ShmRegion&& region,BusHeader* header,std::byte* data,uint64_t capacity)
                :region_{std::move(region)}, header_{header}, data_{data},
              capacity_{capacity}, mask_{capacity-1}, cached_read_pos_{0}, next_seq_{0},
            pending_write_pos_{0}, has_reservation_{false}
            {}  
        public:
            static ByteRingProducer create(const std::string& name, 
                    std::size_t byte_capacity){
                if(!((byte_capacity & (byte_capacity -1)) ==0 && 
                        byte_capacity >= 2*FRAME_ALIGNMENT)){ 
                     throw std::invalid_argument("wrong capacity_configuration");
                }
                ShmRegion region = ShmRegion::create(name, sizeof(BusHeader) + byte_capacity);   
                BusHeader* header = new (region.data()) BusHeader{static_cast<uint32_t>(byte_capacity)};
                //BusHeader* header = region.data();//removed reinterpret cast
                header->ready.store(1, std::memory_order_release);
                std::byte* data = static_cast<std::byte*>(region.data())+sizeof(BusHeader);
                return ByteRingProducer(std::move(region), header, data, byte_capacity);
            }
            
            std::optional<std::span<std::byte>> try_reserve
                (uint16_t msg_type, uint32_t payload_len){
                if(msg_type==SHMBUS_PADDING_MSG 
                        || framed_size(payload_len)>(capacity_>>1)) [[unlikely]]{
                    throw std::invalid_argument
                        ("invalid message type or payload exceeds limit");
                }
                assert(!has_reservation_);
                std::size_t record_size = framed_size(payload_len);
                uint64_t w = header_->write_pos.load(std::memory_order_relaxed);
                uint64_t offset = w & mask_;
                std::size_t remaining = capacity_ - offset;
                std::size_t total_req;
                bool wrap=false;
                if(record_size <= remaining) [[likely]]{
                    total_req = record_size;
                }else{
                    wrap = true;
                    total_req = record_size + remaining;
                }
                std::size_t free_space = capacity_ - (w - cached_read_pos_);
                if(free_space < total_req){
                    cached_read_pos_ = header_->read_pos.load(std::memory_order_acquire);
                    free_space = capacity_ -(w-cached_read_pos_);
                    if(free_space < total_req){
                        return std::nullopt;
                    }
                }
                if(wrap)[[unlikely]]{
                    const auto hdr = MessageHeader{static_cast<uint32_t>(remaining-FRAME_ALIGNMENT),
                            SHMBUS_PADDING_MSG,{},{}};
                    std::memcpy(data_ + offset, &hdr, FRAME_ALIGNMENT);
                    w+=remaining;
                    offset = 0;
                }

                const auto hdr2 = MessageHeader{payload_len, msg_type, 0,next_seq_};
                std::memcpy(data_ + offset, &hdr2, FRAME_ALIGNMENT);
                
                pending_write_pos_ = w + record_size;
                has_reservation_ = true;
                return std::span<std::byte>(data_+offset+FRAME_ALIGNMENT, payload_len);
            }
            void commit(){
                assert(has_reservation_);
                next_seq_++;
                has_reservation_=false;
                header_->write_pos.store(pending_write_pos_, std::memory_order_release);
            }
            
            bool try_push(uint16_t msg_type, std::span<const std::byte> payload){
                
                    std::optional<std::span<std::byte>> reserve = try_reserve(msg_type,static_cast<uint32_t>(payload.size()));
                    if(!reserve) return false;
                    if(!payload.empty())
                        std::memcpy(reserve->data(), payload.data(), payload.size());
                    commit();
                return true;
            }

        };
    class ByteRingConsumer{
    private:
        ShmRegion region_;
        BusHeader* header_;
        std::byte* slots_;
        uint64_t mask_;
        uint64_t cached_write_pos_;
        ByteRingConsumer(ShmRegion&& region,BusHeader* header, std::byte* slots,uint64_t mask,uint64_t cached_write_pos):
            region_{std::move(region)}, header_{header}, slots_{slots}, mask_{mask}, cached_write_pos_{cached_write_pos}{}
    public:
        static ByteRingConsumer open(const std::string& name,std::size_t capacity){
            if(capacity == 0 || (capacity & (capacity -1))!= 0 || capacity<2*FRAME_ALIGNMENT)
                throw std::invalid_argument("capacity must be a power of 2");
            size_t total_bytes = sizeof(BusHeader) + capacity;
            ShmRegion region = ShmRegion::open(name, total_bytes);
            //T* slots = reinterpret_cast<T*>(sizeof(BusHeader) + region.data());
            auto* base = static_cast<std::byte*>(region.data());
            std::byte* slots = sizeof(BusHeader) + base;
            uint64_t mask = capacity  - 1;
            BusHeader* header= static_cast<BusHeader*>(region.data());
            while(header->ready.load(std::memory_order_acquire)==0)
                std::this_thread::yield();
            if(!(header->magic==SHM_MAGIC && header->version == SHM_VERSION && header->capacity==capacity)){
                throw std::runtime_error("Mismatched Headers");
            }
            
            return ByteRingConsumer(std::move(region), header, slots, mask, 0);
        }
        template<typename Handler>
        bool try_poll(Handler&& on_message){
            uint64_t r = header_->read_pos.load(std::memory_order_relaxed);
            if(r==cached_write_pos_){
                cached_write_pos_ = header_->write_pos.load(std::memory_order_acquire);
                if(r==cached_write_pos_)
                    return false;
            }
            uint64_t offset = r&mask_;
            //avoided referencing only two fields of the header as later compatibility issues may arise and compiler will optimize using vectorization whenevery the 2 memcpy are required it will only memcpy those two fields of the struct
            MessageHeader hdr{};
            std::memcpy(&hdr, slots_ + offset, sizeof(MessageHeader));
            std::size_t step = framed_size(hdr.length);

            if(SHMBUS_PADDING_MSG == hdr.msg_type) [[unlikely]]{
                r+=step;
                offset = 0;
                std::memcpy(&hdr, slots_ + offset, sizeof(MessageHeader));
                step = framed_size(hdr.length);
            }
            //calls on_message(msg_header, span<byte> with len and addr in it);
            on_message(hdr, std::span<const std::byte>
                    {slots_+offset+FRAME_ALIGNMENT,hdr.length});
            header_->read_pos.store(r+step, std::memory_order_release);
            return true;
        }
    };

}
