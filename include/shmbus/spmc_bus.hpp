#pragma once

#include "shm_region.hpp"
#include "spmc_layout.hpp"
#include "framing.hpp"
#include "ofd_lock.hpp"
#include <bit>
#include <cstring>
#include <optional>
#include <vector>
#include <memory>
#include <span>
#include <algorithm>
#include <cassert>
#include <stdexcept>
#include <unistd.h>
#include <utility>
#include <thread>
#include <atomic>

namespace shmbus {
    /*
    inline bool release_slot(SpmcHeader* hdr, int idx, 
            uint64_t expected_gen, int unlock_fd=-1) noexcept{
        auto& slot = hdr->consumers[idx];
        if(!slot.generation.compare_exchange_strong(expected_gen, expected_gen+1))//atomic_
            return false;
        const uint16_t clear_bit = static_cast<uint16_t>(~(1u<<idx));
        hdr->reliable_active_mask.fetch_and(clear_bit);//atomic_
        slot.pid.store(0);//atomic_
        if(unlock_fd >=0)
            ofd_unlock(unlock_fd, static_cast<off_t>(idx+1));
        hdr->claimed_mask.fetch_and(clear_bit);//atomic_
        return true;
    }
    *///this idea fails to sequence the operations properly and makes the sigkill into various broken states and also leaks the claimed slot.

    class SpmcProducer {
        ShmRegion region_;
        SpmcHeader *header_;
        std::byte *data_;
        uint64_t capacity_;
//        uint64_t mask_;
        uint64_t cached_min_read_pos_;
        uint64_t next_seq_;
        uint64_t pending_write_pos_;
        uint64_t last_fence_write_pos_;
        bool has_reservation_;

//        uint64_t compute_min_read_pos(const uint64_t w) const {
//            uint64_t min_pos = w;
//            uint64_t mask = header_->reliable_active_mask.load(std::memory_order_acquire);//atomic needs acquire to match the attach release only then we can tell if the read pos syncs or not
//            while (mask != 0) {
//                int bit_index = std::countr_zero(mask);
//                min_pos = std::min(min_pos, header_->consumers[bit_index].read_pos.load(std::memory_order_acquire));//atomic//due to the try_poll releases we need to acquire here so that this line syncs that release
//                //to_assign a memory_ordering
//                //currently using seq_cst for prototyping
//                mask &= (mask - 1);
//            }
//
//            //optimization directly assign to the cached_min_read_pos_
//            //becz it is the only case when we need to call this function
//            //compiler may optimize it directly;
//            return min_pos;
//        }

        /*for memory ordering the function boundary is irrelevant*/
        //so moving this function to its only caller.

        SpmcProducer(ShmRegion &&region, SpmcHeader *header, std::byte *data, uint64_t capacity)
                : region_{std::move(region)}, header_{header}, data_{data},
                  capacity_{capacity},
//              mask_{capacity-1},
                  cached_min_read_pos_{0}, next_seq_{0},
                  pending_write_pos_{0},last_fence_write_pos_{0}, has_reservation_{false} {}

    public:
        uint64_t reaped_count() const noexcept{
            return header_->reaped_count.load(std::memory_order_acquire);
        }

        static SpmcProducer create(const std::string &name,
                                   std::size_t byte_capacity) {
            if (!((byte_capacity & (byte_capacity - 1)) == 0 &&
                  byte_capacity >= 2 * FRAME_ALIGNMENT)) {
                throw std::invalid_argument("wrong capacity_configuration");
            }
            ShmRegion region = ShmRegion::create(name, sizeof(SpmcHeader) + byte_capacity);
            SpmcHeader *header = new(region.data()) SpmcHeader{static_cast<uint64_t>(byte_capacity)};
            //BusHeader* header = region.data();//removed reinterpret cast
            if(!ofd_try_lock(region.fd(), PRODUCER_LOCK_OFFSET)){
                throw std::runtime_error("not able to lock the byte range in shmbus::create()");
            }
         
            header->ready.store(1, std::memory_order_release);//atomic indicates that the non atomic header is created
            std::byte *data = static_cast<std::byte *>(region.data()) + sizeof(SpmcHeader);
            return SpmcProducer(std::move(region), header, data, byte_capacity);
        }


        std::optional<std::span<std::byte>> try_reserve(uint16_t msg_type,
                                                        uint32_t payload_len) {
            if (msg_type == SHMBUS_PADDING_MSG
                || framed_size(payload_len) > (capacity_ >> 1)) [[unlikely]] {
                throw std::invalid_argument
                        ("invalid message type or payload exceeds limit");
            }
            assert(!has_reservation_);
            std::size_t record_size = framed_size(payload_len);
            uint64_t w = header_->write_pos.load(std::memory_order_relaxed);//cuz same thread only stores it so no sync reqd
//            uint64_t offset = w & mask_;
            uint64_t offset = w & (capacity_ - 1);
            std::size_t remaining = capacity_ - offset;
            std::size_t total_req;
            bool wrap = false;
            if (record_size <= remaining) [[likely]] {
                total_req = record_size;
            } else {
                wrap = true;
                total_req = record_size + remaining;
            }

            //this underflows unsigned in case that the writer writes>capacity 
            //std::size_t free_space = capacity_ - (w - cached_min_read_pos_);
            uint64_t used = (w >= cached_min_read_pos_) ? (w - cached_min_read_pos_) : 0;
            std::size_t free_space = (used < capacity_) ? (capacity_ - used) : 0;//computation based on w

            if (free_space < total_req) {

//                cached_min_read_pos_ = compute_min_read_pos(w);//call to func containing atomic
                if(w!=last_fence_write_pos_) { // optimises the spinning on try_reserve when the capacity is small and we require only once to apply the fence not all the time
                    std::atomic_thread_fence(std::memory_order_seq_cst);//required due to dekker problem with the store from commit
                    last_fence_write_pos_= w;
                }
                uint64_t min_pos = w;
                uint16_t mask = header_->reliable_active_mask.load(std::memory_order_acquire);//atomic needs acquire to match the attach release only then we can tell if the read pos syncs or not
                while (mask != 0){
                    int bit_index = std::countr_zero(mask);//computation
                    min_pos = std::min(min_pos, header_->consumers[bit_index].read_pos.load(std::memory_order_acquire));//atomic//due to the try_poll releases we need to acquire here so that this line syncs that release
                    mask &= (mask - 1);//removes lowest set bit
                }
                cached_min_read_pos_ = min_pos;

                //free_space = capacity_ - (w-cached_min_read_pos_);
                used = (w >= cached_min_read_pos_) ? (w - cached_min_read_pos_) : 0;
                free_space = (used < capacity_) ? (capacity_ - used) : 0;

                if (free_space < total_req) {
                    return std::nullopt;
                }
            }
            header_->claim_pos.store(w + total_req, std::memory_order_relaxed);//atomic //may change later memory ordering requirement
            std::atomic_thread_fence(std::memory_order_release);//required for claim pos store which publishes the requirement of the write thread
            //the store memcpy should not go above the claim_pos store
            //acquire does not work are it allows the store-store exchange;
            if (wrap)[[unlikely]] {
                const auto hdr = MessageHeader{static_cast<uint32_t>(remaining - FRAME_ALIGNMENT),
                                               SHMBUS_PADDING_MSG, {}, {}};
                memcpy(data_ + offset, &hdr, FRAME_ALIGNMENT);
                w += remaining;
                offset = 0;
            }

            const auto hdr2 = MessageHeader{payload_len, msg_type, 0, next_seq_};
            memcpy(data_ + offset, &hdr2, FRAME_ALIGNMENT);
            pending_write_pos_ = w + record_size;
            has_reservation_ = true;
            return std::span<std::byte>(data_ + offset + FRAME_ALIGNMENT, payload_len);
        }
        void commit() {
            assert(has_reservation_);
            next_seq_++;
            has_reservation_ = false;
            header_->write_pos.store(pending_write_pos_, std::memory_order_release);//atomic
        }

        bool try_push(uint16_t msg_type, std::span<const std::byte> payload) {
            std::optional<std::span<std::byte>> reserve = try_reserve(msg_type, static_cast<uint32_t>(payload.size()));
            if (!reserve) return false;
            if (!payload.empty())
                memcpy(reserve->data(), payload.data(), payload.size());
            commit();
            return true;
        }
//api func
    };

//Taking a design choice which optimizes but code bloat may occur
//Making two ReliableSpmcConsumer and BestEffortSpmcConsumer seperately
//It makes the ReliableSpmcConsumer faster which is required for low latency
//As it will make the cache tighter for smaller struct for ReliableSpmcConsumer
    struct BusFullError : std::runtime_error {
        using std::runtime_error::runtime_error;
    };

    class ReliableSpmcConsumer {
        ShmRegion region_;
        SpmcHeader *header_;
        std::byte *data_;
        ConsumerSlot *slot_;
        uint64_t mask_;
        int slot_idx_;
        uint64_t local_read_pos_;//optimizes the loading of the atomic read pos 
        uint64_t cached_write_pos_;
        uint64_t local_epoch_{0};

        ReliableSpmcConsumer(ShmRegion &&region, SpmcHeader *header, std::byte *data,
                             ConsumerSlot *slot, uint64_t mask, 
                             int slot_idx, uint64_t cached_write_pos,
                             uint64_t local_epoch) :
            region_{std::move(region)},
                header_{header}, data_{data}, slot_{slot}, mask_{mask}, slot_idx_{slot_idx},
                local_read_pos_{cached_write_pos}, 
                cached_write_pos_{cached_write_pos},
                local_epoch_{local_epoch}{
        }
        void detach() noexcept {
            if (slot_idx_ >= 0) {
                uint64_t expected = make_state(local_epoch_, STATE_ACTIVE);
                if(slot_->state.compare_exchange_strong(expected, make_state(local_epoch_, STATE_DETACHING), std::memory_order_release, std::memory_order_relaxed)){//release not under c++ standard memory model
                    //needs release on sucess as if the process is killed then release sequence formed with the reaper acquire and mask.fetch_andrelease then producer mask.load(acquire) then overwrite data
                    detail::finish_teardown(header_, slot_idx_, local_epoch_);
                }
                
                ofd_unlock(region_.fd(), slot_lock_offset(slot_idx_, local_epoch_));
                //header_->reliable_active_mask.fetch_and(((1 << 16) - 1) ^ (1 << slot_idx_), std::memory_order_release);//atomic //needs to be release due to the function boundary of try poll deleted in -03
                //slot_->pid.store(0, std::memory_order_relaxed);//only stored and no other dependent operations
                //header_->claimed_mask.fetch_and(((1 << 16) - 1) ^ (1 << slot_idx_), std::memory_order_release);//atomic to sync the reliable active mask in attach
                slot_idx_ = -1;
                slot_ = nullptr;
                header_ = nullptr;
            }
        }
    public:
        bool is_producer_alive() const noexcept{
            return ofd_is_locked(region_.fd(), PRODUCER_LOCK_OFFSET);
        }

        ~ReliableSpmcConsumer() noexcept {
            detach();
        }
        static ReliableSpmcConsumer attach(const std::string &name, std::size_t capacity) {
            if (capacity == 0 || (capacity & (capacity - 1)) != 0 || capacity < 2 * FRAME_ALIGNMENT)
                throw std::invalid_argument("capacity must be a power of 2");

            /*gets the shm_region opened*/
            size_t total_bytes = sizeof(SpmcHeader) + capacity;
            ShmRegion region = ShmRegion::open(name, total_bytes);
            auto *base = static_cast<std::byte *>(region.data());
            std::byte *slots = sizeof(SpmcHeader) + base;
            uint64_t mask = capacity - 1;
            SpmcHeader *header = static_cast<SpmcHeader *>(region.data());

            //waits for construction acquires the ready to know that construction is done
            while (header->ready.load(std::memory_order_acquire) == 0)//atomic loops till the header is finished constructing
                std::this_thread::yield();
            //basic checks
            if (!(header->magic == SHM_MAGIC && header->version == SHM_VERSION &&
                  header->capacity == capacity)) {
                throw std::runtime_error("Mismatched Headers");
            }
     
     /*
            //A CAS LOOP on cold path -> gets the slot index
            uint16_t expected_mask = header->claimed_mask.load(std::memory_order_relaxed);//atomic // to sync the reliable mask here from the detach //no need to sync it is fine
            uint16_t new_mask;
            uint8_t index;
            do {
                index = std::countr_one(expected_mask);
                if (index >= MAX_CONSUMERS) throw std::runtime_error("max consumers reached");
                new_mask = static_cast<uint16_t>(expected_mask | (1 << index));//computes a index using expected mask and generates new mask
            } while (!header->claimed_mask.compare_exchange_strong(expected_mask, new_mask,
                                                                   std::memory_order_acquire,std::memory_order::relaxed));//atomic
            //used strong as the operations in loop are also costly to the hot_path

*///adding more states and therefore more failure points are there where one thread makes progress and other threads fail.

            uint64_t expected_word = header->claimed_word.load(std::memory_order_acquire);
            uint8_t index = 0;
            uint64_t my_epoch = 0;
            ConsumerSlot* slot =nullptr;
            for(;;){
                const uint16_t claimed_bits = static_cast<uint16_t>(expected_word& 0xFFFFu);
                index = static_cast<uint8_t>(std::countr_one(claimed_bits));
                if(index>=MAX_CONSUMERS)
                    throw BusFullError("max consumers reached");
                slot = &(header->consumers[index]);
                uint64_t s_before = slot->state.load(std::memory_order_relaxed);//protected by acquire on claimed_word
                if((s_before&STATE_MASK)!=STATE_IDLE){//another attach already occupied this slot
                    expected_word = header->claimed_word.load(std::memory_order_acquire);//sync with teardown
                    continue;
                }

                const uint64_t new_word = (expected_word + (1ULL<<16)) | (1u<<index);
                if(!header->claimed_word.compare_exchange_strong(expected_word,new_word,std::memory_order_relaxed , std::memory_order_acquire))//failure continues thus needs acquire,
                    //sucess can be relaxed as the slot teardowns are already sw the claimed_word and if this is able to claim the slot index then other fails.
                    continue;
                my_epoch = s_before >>2;
                
                //after cas locking a choice of design pattern to be less dependent on the kernel mechanics and keeping the contention handling with the program
                
                //lock might fail spuriously as it is a syscall
                // a syscall will block reodering of the later if() checks
                if(!ofd_try_lock(region.fd(), slot_lock_offset(index, my_epoch))) [[unlikely]]{
                    //tries to teardown in case the lock failed spuriously
                    //calls the cmpexchange to try to tear if the reaper is also doing the same compare exchange and one wins it
                    //the below two lines are making errors due to the broken invariant that two threads this thread and the reaper both can call teardown
//                    if(slot->state.compare_exchange_strong(s_before, make_state(my_epoch, STATE_DETACHING)))
//                        detail::finish_teardown(header, index, my_epoch);
                    throw std::runtime_error("not able to acquire lock on byte range");
                }

                //before the lock acquired if the thread was preempted then the reaper reaps it and advances the state then this thread got the lock on the old state and should ideally not get the active because it is reaped thus we need a compare_exchange instead of store
                //also solves another race in which the consumer claimed the word then the reaper checked if the thread is locked and found no, then this thread locks and the reaper now wins the CAS idle to detached then this thread should fail here and the reaper will finish teardown

                if(!slot->state.compare_exchange_strong(s_before, make_state(my_epoch, STATE_ACTIVE), std::memory_order_release, std::memory_order_relaxed)){//failure will write to the claimed_word.load whcih is acquire, the sucess will cause the publishing of the state active thus release to the reap_once
                    ofd_unlock(region.fd(), slot_lock_offset(index, my_epoch));
                    expected_word = header->claimed_word.load(std::memory_order_acquire);
                    continue;
                }
                break;

            }

            uint64_t start_pos = header->write_pos.load(std::memory_order_relaxed);//atomic does not need sync with other atomics
            //ConsumerSlot* slot = &(header->consumers[index]);
            slot->read_pos.store(start_pos,std::memory_order_relaxed);//atomic this can be relaxed as not observed by any other thread this operation
            slot->pid.store(::getpid(),std::memory_order_relaxed);//currently no loads are there and does not need sync
//            slot->overrun_count.store(0, std::memory_order_relaxed);//currently no loads are there and does not need sync

            //one of the approach{
//            header->reliable_active_mask.fetch_or(1 << index,std::memory_order_release);//atomic //release should be there
//            //acquire also required as the below load cannot go above this and the load cannot release
//
//            std::atomic_thread_fence(std::memory_order_seq_cst);
//            //required as before fetch_or the minimum read may have exceeded upto the below header->write_pos.load()
//            // //--may--be--optimized
//            uint64_t w_after = header->write_pos.load(std::memory_order_relaxed);//atomic does not need any more sync
            //} second approach {
            header->reliable_active_mask.fetch_or(1 << index,std::memory_order_seq_cst);//atomic //release should be there
            //acquire also required as the below load cannot go above this and the load cannot release

            //required as before fetch_or the minimum read may have exceeded upto the below header->write_pos.load()
            // //--may--be--optimized
            uint64_t w_after = header->write_pos.load(std::memory_order_seq_cst);//atomic does not need any more sync
            //}this approach is faster due to assemby ins generated on both arm and x86 are better for this even though it has the seq_cst which applies acquire on the fetch_or
            slot->read_pos.store(w_after,std::memory_order_relaxed);//atomic this does not publish data maybe relaxed

            return ReliableSpmcConsumer(std::move(region), header, slots,
                                        slot, mask, index,
                                        w_after, my_epoch);
        }


        //cannot copy as it will lead to the copyconsumer being not registered in the bitmask of the header and will become non reliable
        ReliableSpmcConsumer(const ReliableSpmcConsumer &) = delete;

        ReliableSpmcConsumer &operator=(const ReliableSpmcConsumer &) = delete;

        ReliableSpmcConsumer(ReliableSpmcConsumer &&other) noexcept
                : region_{std::move(other.region_)},
                  header_{std::exchange(other.header_, nullptr)},
                  data_{std::exchange(other.data_, nullptr)},
                  slot_{std::exchange(other.slot_, nullptr)},
                  mask_{other.mask_},
                  slot_idx_{std::exchange(other.slot_idx_, -1)},
                  local_read_pos_{other.local_read_pos_},
                  cached_write_pos_{other.cached_write_pos_},
                  local_epoch_{std::exchange(other.local_epoch_, 0)}
                    {}

        ReliableSpmcConsumer &operator=(ReliableSpmcConsumer &&other) noexcept {
            if (this != &other) {
                detach();
                region_ = std::move(other.region_);
                header_ = std::exchange(other.header_, nullptr);
                data_ = std::exchange(other.data_, nullptr);
                slot_ = std::exchange(other.slot_, nullptr);
                mask_ = other.mask_;
                slot_idx_ = std::exchange(other.slot_idx_, -1);
                local_read_pos_ = other.local_read_pos_;
                cached_write_pos_ = other.cached_write_pos_;
                local_epoch_ = std::exchange(other.local_epoch_, 0);
            }
            return *this;
        }

        template<typename Handler>
        bool try_poll(Handler &&on_message) {
            if (local_read_pos_ == cached_write_pos_) {
                cached_write_pos_ = header_->write_pos.load(std::memory_order_acquire);//atomic //to avoid reordering with the below if statement we need acquire which will sync with the release in
                if (local_read_pos_ == cached_write_pos_)
                    return false;
            }
            uint64_t offset = local_read_pos_ & mask_;
            //avoided referencing only two fields of the header as later compatibility issues may arise and compiler will optimize using vectorization whenevery the 2 memcpy are required it will only memcpy those two fields of the struct
            MessageHeader hdr{};
            std::memcpy(&hdr, data_ + offset, sizeof(MessageHeader));
            std::size_t step = framed_size(hdr.length);

            if (SHMBUS_PADDING_MSG == hdr.msg_type) [[unlikely]] {
                local_read_pos_ += step;
                offset = 0;
                std::memcpy(&hdr, data_ + offset, sizeof(MessageHeader));
                step = framed_size(hdr.length);
            }
            //calls on_message(msg_header, span<byte> with len and addr in it);
            on_message(hdr, std::span<const std::byte>
                    {data_ + offset + FRAME_ALIGNMENT, hdr.length});
            local_read_pos_ += step;
            slot_->read_pos.store(local_read_pos_,std::memory_order_release);//atomic//needs release as otherwise it can be reordered before on_msg which will lead to the race btwn writer and this func
            return true;
        }
    };

    enum class PollStatus : uint8_t {
        Empty, Message, Overrun
    };
    class BestEffortSpmcConsumer{
        ShmRegion region_;
        const SpmcHeader* header_;
        const std::byte* data_;
        uint64_t mask_;
        uint64_t local_read_pos_;
        uint64_t cached_write_pos_;
        uint64_t overrun_count_;
        std::vector<std::byte> log_book;
        BestEffortSpmcConsumer(ShmRegion&& reg, SpmcHeader* hdr,const std::byte* slots, uint64_t mask, uint64_t start_pos):
        region_{std::move(reg)}, header_{hdr}, data_{slots},
        mask_{mask}, local_read_pos_{start_pos},
        cached_write_pos_{start_pos}, overrun_count_{0}, log_book{std::vector<std::byte>((mask+1)>> 1)}
        {}

        PollStatus resync_on_overrun() noexcept{
            ++overrun_count_;
            uint64_t w = header_->write_pos.load(std::memory_order_relaxed);//atomic does not read any shared data later thus no acquire required
            local_read_pos_ = w;
            cached_write_pos_ = w;
            return PollStatus::Overrun;
        }
    public:
        bool is_producer_alive()const noexcept{
            return ofd_is_locked(region_.fd(), PRODUCER_LOCK_OFFSET);
        }

        BestEffortSpmcConsumer& operator=(const BestEffortSpmcConsumer&)=delete;
        BestEffortSpmcConsumer(const BestEffortSpmcConsumer&)=delete;
        BestEffortSpmcConsumer& operator=(BestEffortSpmcConsumer&&)=default;
        BestEffortSpmcConsumer(BestEffortSpmcConsumer&&)=default;

        [[nodiscard]] uint64_t overrun_count() const noexcept {return overrun_count_;}

        static BestEffortSpmcConsumer attach(const std::string& name, std::size_t capacity){
            if (capacity == 0 || (capacity & (capacity - 1)) != 0 || capacity < 2 * FRAME_ALIGNMENT)
                throw std::invalid_argument("capacity must be a power of 2");
            /*gets the shm_region opened*/
            size_t total_bytes = sizeof(SpmcHeader) + capacity;
            ShmRegion region = ShmRegion::open(name, total_bytes);
            auto *base = static_cast<std::byte *>(region.data());
            std::byte *slots = sizeof(SpmcHeader) + base;
            uint64_t mask = capacity - 1;
            SpmcHeader *header = static_cast<SpmcHeader *>(region.data());

            //waits for construction acquires the ready to know that construction is done
            while (header->ready.load(std::memory_order_acquire) == 0)//atomic loops till the header is finished constructing
                std::this_thread::yield();
            //basic checks
            if (!(header->magic == SHM_MAGIC && header->version == SHM_VERSION &&
                  header->capacity == capacity)) {
                throw std::runtime_error("Mismatched Headers");
            }
            uint64_t start_pos = header->write_pos.load(std::memory_order_acquire);//atomic after this func-> the try_poll will read the data so need the sync with the write
            return BestEffortSpmcConsumer(std::move(region), header, slots, mask, start_pos);
        }

        template<typename Handler>
        PollStatus try_poll(Handler&& on_message){
            if(local_read_pos_==cached_write_pos_){
                cached_write_pos_ = header_->write_pos.load(std::memory_order_acquire);//atomic
                if(local_read_pos_==cached_write_pos_){
                    return PollStatus::Empty;
                }
            }
            const uint64_t start_pos = local_read_pos_;
            uint64_t r = local_read_pos_;
//            uint64_t capacity_ = (mask_+1);

            uint64_t c_before = header_->claim_pos.load(std::memory_order_relaxed);//atomic

            if(c_before - start_pos > (mask_+1)){
                return resync_on_overrun();
            }

            uint64_t offset = r&mask_;
            MessageHeader hdr{};
            std::memcpy(&hdr, data_+offset, sizeof(MessageHeader));

            if(hdr.msg_type==SHMBUS_PADDING_MSG) [[unlikely]]{
                //the copy of the hdr may be torn half of it may be from the previous iteration and half after the capcity was full
                if(hdr.length>(mask_+1)-offset-FRAME_ALIGNMENT){return resync_on_overrun();}
                std::size_t pad_step = framed_size(hdr.length);
                // torn read leads to wrong length which may fit with frame_alignment but not exactly
                if(pad_step!=(mask_+1)-offset){return resync_on_overrun();}
                r+=pad_step;
                offset=0;
                std::memcpy(&hdr, data_, sizeof(MessageHeader));
                //the offset 0 msg may be torn in a edge case such that the 0xFFFF is read which leads to overrun
                if(hdr.msg_type==SHMBUS_PADDING_MSG){return resync_on_overrun();}
            }

            //for real msg after checked for padding
            //checks size boundary proper
            if(hdr.length > ((mask_+1)>>1) - FRAME_ALIGNMENT){return resync_on_overrun();}
            std::size_t step = framed_size(hdr.length);
            if(step > ((mask_+1)>>1) || step > (mask_+1)-offset){return resync_on_overrun();}

            if(hdr.length!=0){std::memcpy(log_book.data(), data_+offset+FRAME_ALIGNMENT,hdr.length);}

            std::atomic_thread_fence(std::memory_order_acquire);//all loads of data should not exchange with this
            uint64_t c_after = header_->claim_pos.load(std::memory_order_relaxed);//atomic
            if(c_after-start_pos > (mask_+1)){return resync_on_overrun();}//equality is not a issue

            local_read_pos_ = r+step;
            on_message(hdr, std::span<const std::byte>{log_book.data(), hdr.length});
            return PollStatus::Message;
        }
    };
}
