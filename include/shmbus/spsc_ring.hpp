#pragma once

#include <atomic>
#include "shm_region.hpp"
#include "layout.hpp"
#include <type_traits>
#include <thread>
#include <stdexcept>
#include <cstddef>
#include <utility>


namespace shmbus{

template<typename T>
    requires std::is_trivially_copyable_v<T>
class SPSC_Producer{
private:
    ShmRegion region_;
    BusHeader* header_;
    T* slots_;
    uint64_t mask_;
    uint64_t cached_read_pos_;
    SPSC_Producer(ShmRegion&& region,BusHeader* header, T* slots,uint64_t mask,uint64_t cached_read_pos): 
        region_{std::move(region)}, header_{header}, slots_{slots}, mask_{mask}, cached_read_pos_{cached_read_pos}{
        header_->ready.store(1, std::memory_order_release);
    }
public:
    static SPSC_Producer create(const std::string& name, size_t capacity){
        if(capacity == 0 || (capacity & (capacity -1)) != 0)
            throw std::invalid_argument("capacity must be a power of 2");
        size_t total_bytes = sizeof(BusHeader) + capacity * sizeof(T);
        ShmRegion region = ShmRegion::create(name,total_bytes);
        new (region.data()) BusHeader{static_cast<uint32_t>(capacity)};
        //T* slots = reinterpret_cast<T*>(sizeof(BusHeader) + region.data());//no pointer arithmetic on void*
        auto* base = static_cast<std::byte*>(region.data());
        T* slots = reinterpret_cast<T*>(sizeof(BusHeader) + base);
        uint64_t mask = capacity - 1;
        BusHeader* header = static_cast<BusHeader*>(region.data());
        return SPSC_Producer(std::move(region), header, slots, mask, 0);
    }
    bool try_push(const T& value){
        auto w = header_->write_pos.load(std::memory_order_relaxed);
        if(w - cached_read_pos_ == mask_+1){//mask_+1 may be optimized to capacity_ member
            cached_read_pos_ = header_->read_pos.load(std::memory_order_acquire);
            if(w - cached_read_pos_ == mask_+1){
                return false;
            }
        }
        slots_[w & mask_] = value;
        header_->write_pos.store(w+1, std::memory_order_release);
        return true;
    }
};

template<typename T>
    requires std::is_trivially_copyable_v<T>
class SPSC_Consumer{
private:
    ShmRegion region_;
    BusHeader* header_;
    T* slots_;
    uint64_t mask_;
    uint64_t cached_write_pos_;
    SPSC_Consumer(ShmRegion&& region,BusHeader* header, T* slots,uint64_t mask,uint64_t cached_write_pos): 
        region_{std::move(region)}, header_{header}, slots_{slots}, mask_{mask}, cached_write_pos_{cached_write_pos}{}
public:
    static SPSC_Consumer open(const std::string& name, size_t capacity){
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
        
        return SPSC_Consumer(std::move(region), header, slots, mask, 0);
    }
    bool try_pop(T& value){
        auto r = header_->read_pos.load(std::memory_order_relaxed);
        if(cached_write_pos_ == r){
            cached_write_pos_ = header_->write_pos.load(std::memory_order_acquire);
            if(cached_write_pos_ == r){
                return false;
            }
        }
        value = *(slots_ + (r & mask_));
        header_->read_pos.store(r+1, std::memory_order_release);//not to mask here it will ambiguity with the full and empty queue
        return true;
    }
};
}
