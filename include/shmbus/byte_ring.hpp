#pragma once

#include "shm_region.hpp"
#include "layout.hpp"
#include "frame.hpp"

#include <memory.h>
#include <cstddef>
#include <atomic>
#include <optional>
#include <span>

namespace shmbus{

    template<typename T>
        requires is_trivially_copyable_v<T>
        class ByteRingProducer{
            ShmRegion region_;
            BusHeader* header_;
            void* data_;
            uint64_t capacity_; //optimization as indicated in the SPSC_Producer
            uint64_t mask_;
            uint64_t cached_read_pos_;
            uint64_t next_seq_;
            uint64_t pending_write_pos_; //
            bool has_reservation_;
            
            ByteRingProducer(ShmRegion region,BusHeader* header,void* data,uint64_t capacity)
                :region_{std::move(region)}, header_{header}, data_{data},
              capacity_{capacity}, mask_{capacity-1}, cached_read_pos_{0}, next_seq_{0},
            pending_write_pos_{0}, has_reservation_{false}
            {}  
        public:
            static ByteRingProducer create(const std::string& name, 
                    std::size_t byte_capacity){
                ShmRegion region;
                if((byte_capacity & (byte_capacity -1)) ==0 && 
                        byte_capacity >= 2*FRAME_ALIGNMENT){ 
                    region = ShmRegion::create(name, sizeof(BusHeader) + byte_capacity);   
                }else{
                    throw std::runtime_error("wrong capacity_configuration");
                }
                new (region.data()) BusHeader{byte_capacity};
                header = static_cast<BusHeader*>(region);
                ready.store(1, std::memory_order_release);
                void* data = static_cast<BusHeader*>(region.data())+1;
                return ByteRingProducer(region, header, data, byte_capacity);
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
                uint64_t offset = w & mask;
                std::size_t remaining = capacity_ - offset;
                std::size_t total_req;
                bool wrap=false;
                if(record_size <= remaining) [[likely]]{
                    wrap = true;
                    total_req = record_size;
                }else{
                    total_req = record_size + remaining;
                }
                std::size_t free_space = capacity_ - (w - cached_read_pos_);
                if(free_space < total_needed){
                    cached_read_pos_ = header_->read_pos.load(std::memory_order_acquire);
                    if(free_space < total_needed){
                        return std::nullopt;
                    }
                }
                if(wrap)[[unlikely]]{
                    std::memcpy(data_ + offset, MessageHeader{remaining-FRAME_ALIGNMENT,
                            SHMBUS_PADDING_MSG}, FRAME_ALIGNMENT);
                    w+=remaining;
                    std::memcpy(data_,MessageHeader{payload_len, msg_type, 0,next_seq_},
                            FRAME_ALIGNMENT);   
                }else{
                    std::memcpy(data_ + offset, MessageHeader{payload_len, msg_type, 0,next_seq_}, FRAME_ALIGNMENT);
                }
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
            
            bool try_push(uint16_t msg_type, std::span<std::byte> payload){
                if(!payload.empty()){
                    std::span<std::byte> reserve = try_reserve(msg_type,static_cast<uint32_t>
                            (payload.size()));
                    if(!reserve) return false;
                    std::memcpy(reserve->data(), payload.data(), payload.size());
                }
                return true;
            }

        };
    template<typename T>
    requires std::is_trivially_copyable_v<T>
    class ByteRingConsumer{
    private:
        ShmRegion region_;
        BusHeader* header_;
        T* slots_;
        uint64_t mask_;
        uint64_t cached_write_pos_;
        ByteRingConsumer(ShmRegion&& region,BusHeader* header, T* slots,uint64_t mask,uint64_t cached_write_pos): 
            region_{std::move(region)}, header_{header}, slots_{slots}, mask_{mask}, cached_write_pos_{cached_write_pos}{}
    public:
        static ByteRingConsumer open(const std::string& name,std::size_t capacity){
            if(capacity == 0 || (capacity & (capacity -1)) != 0)
                throw std::invalid_argument("capacity must be a power of 2");
            size_t total_bytes = sizeof(BusHeader) + capacity * sizeof(T);
            ShmRegion region = ShmRegion::open(name, total_bytes);
            //T* slots = reinterpret_cast<T*>(sizeof(BusHeader) + region.data());
            auto* base = static_cast<std::byte*>(region.data());
            T* slots = reinterpret_cast<T*>(sizeof(BusHeader) + base);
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
            size_t r = header_->read_pos.load(std::memory_order_relaxed);
            if(r==cached_write_pos_){
                cached_write_pos_ = header->write_pos.load(std::memory_order_acquire);
                if(r==cached_write_pos_)
                    return false;
            }
            if(SHMBUS_PADDING_MSG == static_cast<uint16_t>((r&mask)+4)) [[unlikely]]{
                r+=FRAME_ALIGNMENT;
            }
            Handler(static_cast<uint16_t>((r&mask)+4), std::span<const std::byte>
                    {slots_+(r&mask)+FRAME_ALIGNMENT,static_cast<uint32_t>(r&mask)});
            header_->read_pos.store(r+framed_size(static_cast<uint32_t>(r&mask)),
                    std::memory_order_release);
            return true;
        }
    };

}
