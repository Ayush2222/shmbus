#pragma once

#include "shm_region.hpp"
#include "spmc_layout.hpp"
#include "framing.hpp"
#include <bit>
#include <cstring>
#include <optional>
#include <memory>
#include <span>
#include <algorithm>
#include <cassert>
#include <stdexcept>
#include <unistd.h>
#include <utility>
#include <thread>
#include <atomic>

namespace shmbus{
    class SpmcProducer{
        ShmRegion region_;
        SpmcHeader* header_;
        std::byte* data_;
        uint64_t capacity_;
        uint64_t mask_;
        uint64_t cached_min_read_pos_;
        uint64_t next_seq_;
        uint64_t pending_write_pos_;
        bool has_reservation_;
        
        uint64_t compute_min_read_pos(const uint64_t w)const{
            uint64_t min_pos = w;
            uint64_t mask = header_->reliable_active_mask.load();//atomic
            while(mask!=0){
                int bit_index = std::countr_zero(mask);
                min_pos = std::min(min_pos, header_->consumers[bit_index].read_pos.load());
                //to_assign a memory_ordering
                //currently using seq_cst for prototyping
                mask&=(mask-1);
            }

            //optimization directly assign to the cached_min_read_pos_
            //becz it is the only case when we need to call this function
            //compiler may optimize it directly;
            return min_pos;
        }

        SpmcProducer(ShmRegion&& region,SpmcHeader* header,std::byte* data,uint64_t capacity)
                :region_{std::move(region)}, header_{header}, data_{data},
              capacity_{capacity}, mask_{capacity-1}, cached_min_read_pos_{0}, next_seq_{0},
            pending_write_pos_{0}, has_reservation_{false}
            {}  
        public:
        static SpmcProducer create(const std::string& name, 
                std::size_t byte_capacity){
            if(!((byte_capacity & (byte_capacity -1)) ==0 && 
                    byte_capacity >= 2*FRAME_ALIGNMENT)){ 
                 throw std::invalid_argument("wrong capacity_configuration");
            }
            ShmRegion region = ShmRegion::create(name, sizeof(SpmcHeader) + byte_capacity);   
            SpmcHeader* header = new (region.data()) SpmcHeader{static_cast<uint32_t>(byte_capacity)};
            //BusHeader* header = region.data();//removed reinterpret cast
            header->ready.store(1, std::memory_order_release);
            std::byte* data = static_cast<std::byte*>(region.data())+sizeof(SpmcHeader);
            return SpmcProducer(std::move(region), header, data, byte_capacity);
        }
        
        std::optional<std::span<std::byte>> try_reserve(uint16_t  msg_type, 
                uint32_t payload_len){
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

            //this underflows unsigned in case that the writer writes>capacity 
            //std::size_t free_space = capacity_ - (w - cached_min_read_pos_);
            uint64_t used = (w >= cached_min_read_pos_) ? (w-cached_min_read_pos_) : 0;
            std::size_t free_space = (used<capacity_) ? (capacity_-used) : 0;
            if(free_space < total_req){
                cached_min_read_pos_ = compute_min_read_pos(w);//call to func containing atomic
                //free_space = capacity_ - (w-cached_min_read_pos_);
                used = (w >= cached_min_read_pos_) ? (w-cached_min_read_pos_) : 0;
                free_space = (used<capacity_) ? (capacity_-used) : 0;
                
                if(free_space < total_req){
                    return std::nullopt;
                }
            }
            header_->claim_pos.store(w+total_req);//atomic
            
             if(wrap)[[unlikely]]{
                    const auto hdr = MessageHeader{static_cast<uint32_t>(remaining-FRAME_ALIGNMENT),
                            SHMBUS_PADDING_MSG};
                    memcpy(data_ + offset, &hdr, FRAME_ALIGNMENT);
                    w+=remaining;
                    offset = 0;
                }

                const auto hdr2 = MessageHeader{payload_len, msg_type, 0,next_seq_};
                memcpy(data_ + offset, &hdr2, FRAME_ALIGNMENT);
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
                        memcpy(reserve->data(), payload.data(), payload.size());
                    commit();
                return true;
           }

    };

    enum class PollStatus : uint8_t {Empty, Message, Overrun};
//Taking a design choice which optimizes but code bloat may occur
//Making two ReliableSpmcConsumer and BestEffortSpmcConsumer seperately
//It makes the ReliableSpmcConsumer faster which is required for low latency
//As it will make the cache tighter for smaller struct for ReliableSpmcConsumer

    class ReliableSpmcConsumer{
        ShmRegion region_;
        SpmcHeader* header_;
        std::byte* data_;
        ConsumerSlot* slot_;
        uint64_t mask_;
        int slot_idx_;
        uint64_t local_read_pos_;//optimizes the loading of the atomic read pos 
        uint64_t cached_write_pos_;
        ReliableSpmcConsumer(ShmRegion&& region,SpmcHeader* header, std::byte* data,
                ConsumerSlot* slot, uint64_t mask, int slot_idx, uint64_t cached_write_pos): 
            region_{std::move(region)},
            header_{header}, data_{data}, slot_{slot}, mask_{mask}, slot_idx_{slot_idx}, 
            local_read_pos_{cached_write_pos},cached_write_pos_{cached_write_pos}{
        }
        
        void detach() noexcept{
            if(slot_idx_>=0){
                header_->reliable_active_mask.fetch_and(((1<<16)-1)^(1<<slot_idx_));//atomic
                slot_->pid.store(0);
                header_->claimed_mask.fetch_and(((1<<16)-1)^(1<<slot_idx_));
                slot_idx_ = -1;
                slot_ = nullptr;
                header_ = nullptr;
            }
        }

        public:
        ~ReliableSpmcConsumer() noexcept{
            detach();
        }

        static ReliableSpmcConsumer attach(const std::string& name, std::size_t capacity){
            if(capacity == 0 || (capacity & (capacity -1))!= 0 || capacity<2*FRAME_ALIGNMENT)
                throw std::invalid_argument("capacity must be a power of 2");
            size_t total_bytes = sizeof(SpmcHeader) + capacity;
            ShmRegion region = ShmRegion::open(name, total_bytes);
            auto* base = static_cast<std::byte*>(region.data());
           std::byte* slots = sizeof(SpmcHeader) + base;
            uint64_t mask = capacity  - 1;
            SpmcHeader* header= static_cast<SpmcHeader*>(region.data());
            while(header->ready.load(std::memory_order_acquire)==0)
                std::this_thread::yield();
            if(!(header->magic==SHM_MAGIC && header->version == SHM_VERSION && 
                        header->capacity==capacity)){
                throw std::runtime_error("Mismatched Headers");
            }
            //A CAS LOOP on cold path
            uint16_t expected_mask = header->claimed_mask.load();//atomic
            uint16_t new_mask;
            ConsumerSlot* slot;
            uint8_t index;
            do{
                index = std::countr_one(expected_mask);
                if(index>=MAX_CONSUMERS) throw std::runtime_error("max consumers reached");
                new_mask = static_cast<uint16_t>(expected_mask | (1<<index));
                //used strong as the operations in loop are also costly to the hot_path
            }while(!header->claimed_mask.
                    compare_exchange_strong(expected_mask, new_mask));//atomic

            uint64_t start_pos = header->write_pos.load();//atomic
            slot = (index+&(header->consumers[0]));
            slot->read_pos.store(start_pos);//atomic
            slot->pid = ::getpid();
            slot->overrun_count = 0;
            

            header->reliable_active_mask.fetch_or(1<<index);//atomic

            //required as before fetch_or the minimum read may have exceeded upto the below header->write_pos.load()
            //--may--be--optimized
            uint64_t w_after = header->write_pos.load();
            slot->read_pos.store(w_after);

            return ReliableSpmcConsumer(std::move(region),header,slots, 
                    slot, mask,index,
                    w_after);
        }
        

        //cannot copy as it will lead to the copyconsumer being not registered in the bitmask of the header and will become non reliable
        ReliableSpmcConsumer(const ReliableSpmcConsumer&)=delete;
        ReliableSpmcConsumer& operator=(const ReliableSpmcConsumer&)=delete;
    
        ReliableSpmcConsumer(ReliableSpmcConsumer&& other) noexcept
            : region_{std::move(other.region_)},
            header_{std::exchange(other.header_, nullptr)},
            data_{std::exchange(other.data_, nullptr)},
            slot_{std::exchange(other.slot_, nullptr)},
            mask_{other.mask_},
            slot_idx_{std::exchange(other.slot_idx_, -1)},
            local_read_pos_{other.local_read_pos_},
            cached_write_pos_{other.cached_write_pos_} {}

        ReliableSpmcConsumer& operator=(ReliableSpmcConsumer&& other) noexcept{
            if(this!=&other){
                detach();
                region_=std::move(other.region_);
                header_=std::exchange(other.header_, nullptr);
                data_ = std::exchange(other.data_, nullptr);
                slot_ = std::exchange(other.slot_, nullptr);
                mask_ = other.mask_;
                slot_idx_ = std::exchange(other.slot_idx_, -1);
                local_read_pos_ = other.local_read_pos_;
                cached_write_pos_ = other.cached_write_pos_;
            }
            return *this;
        }

        template<typename Handler>
            bool try_poll(Handler&& on_message){
                if(local_read_pos_==cached_write_pos_){
                    cached_write_pos_ = header_->write_pos.load();//atomic
                    if(local_read_pos_==cached_write_pos_)
                        return false;
                }
                uint64_t offset =local_read_pos_&mask_;
                //avoided referencing only two fields of the header as later compatibility issues may arise and compiler will optimize using vectorization whenevery the 2 memcpy are required it will only memcpy those two fields of the struct
                    MessageHeader hdr{};
                    std::memcpy(&hdr, data_ + offset, sizeof(MessageHeader));
                    std::size_t step = framed_size(hdr.length);

                    if(SHMBUS_PADDING_MSG == hdr.msg_type) [[unlikely]]{
                        local_read_pos_+=step;
                        offset = 0;
                        std::memcpy(&hdr, data_ + offset, sizeof(MessageHeader));
                        step = framed_size(hdr.length);
                    }
                    //calls on_message(msg_header, span<byte> with len and addr in it);
                    on_message(hdr, std::span<const std::byte>
                            {data_+offset+FRAME_ALIGNMENT,hdr.length});
                    local_read_pos_+=step;
                    slot_->read_pos.store(local_read_pos_);//atomic
                    return true;
            }
    };

}
