#pragma once
#include "spmc_layout.hpp"
#include "shm_region.hpp"
#include "ofd_lock.hpp"
#include <thread>
#include <stdexcept>
#include <string>
#include <array>
#include <iostream> //temporary --can be deleted
namespace shmbus{
    class SpmcReaper{
        ShmRegion region_;
        SpmcHeader* header_;
        std::array<uint64_t, MAX_CONSUMERS> seen_idle_state_{};
        std::array<bool, MAX_CONSUMERS> has_seen_idle_{};
        SpmcReaper(ShmRegion&& reg, SpmcHeader* header): region_{std::move(reg)}, header_{header}{}
        public:
        static SpmcReaper attach(const std::string& name, std::size_t capacity){
            std::size_t total_bytes = sizeof(SpmcHeader) + capacity;
            ShmRegion region = ShmRegion::open(name, total_bytes);
            SpmcHeader *header = static_cast<SpmcHeader *>(region.data());

            while (header->ready.load(std::memory_order_acquire) == 0)//atomic loops till the header is finished constructing
                std::this_thread::yield();
            if (!(header->magic == SHM_MAGIC && header->version == SHM_VERSION &&
                  header->capacity == capacity)) {
                throw std::runtime_error("Mismatched Headers");
            }
            return SpmcReaper(std::move(region), header);
        }        
        std::size_t reap_once() noexcept{
            if(!ofd_try_lock(region_.fd(), REAPER_LOCK_OFFSET)) return 0;
            uint16_t mask = static_cast<uint16_t>(0xFFFFu & header_->claimed_word.load(std::memory_order_acquire));//sync with teardown
            std::size_t reaped = 0;
            for(uint64_t i =0;i<MAX_CONSUMERS;++i){
                if(!(mask & (1u<<i))){
                    has_seen_idle_[i]=false;
                    continue;
                }
                ConsumerSlot* slot = &(header_->consumers[i]);
                int fd = region_.fd();
                uint64_t s = slot->state.load(std::memory_order_acquire); //to sync with the cas whihc releases the state in attach
                uint64_t st = s&STATE_MASK;//may to optimised datatype
                uint64_t epoch = s>>2;
                if(st==STATE_ACTIVE){
                    has_seen_idle_[i] = false;//a TOCTOU requires CAS
                    if(!ofd_is_locked(fd, slot_lock_offset(i, epoch))){
                        if(slot->state.compare_exchange_strong(s, (epoch<<2)|STATE_DETACHING, std::memory_order_relaxed, std::memory_order_relaxed)){
                            detail::finish_teardown(header_, i, epoch);
                            reaped+=1;
                            header_->reaped_count.fetch_add(1, std::memory_order_release);//release
                        }
                    }
                }else if(st==STATE_DETACHING){
                    has_seen_idle_[i] = false;
                    if(!ofd_is_locked(fd,slot_lock_offset(i, epoch)) &&  slot->state.load(std::memory_order_relaxed)==s){// can be relaxed as the same mask loaded goes into finish teardown and otherwise again with acquire we are loading the mask in the next iteration
                        detail::finish_teardown(header_, i, epoch);
                        reaped+=1;
                        header_->reaped_count.fetch_add(1, std::memory_order_release);
                    }
                }else if(st==STATE_IDLE){
                    if(ofd_is_locked(fd, slot_lock_offset(i,epoch))
                            ||(epoch>0 && ofd_is_locked(fd, slot_lock_offset(i, epoch-1)))){
                        //the epoch-1 check is required as the detach process might be ongoing inwhich the lock is still held and the epoch was increased before getting preempted
                        has_seen_idle_[i] = false;continue;
                    }
                    if((header_->claimed_word.load(std::memory_order_relaxed) & (1ULL << i)) !=0){//this load does not access any shared data and does not guard the load of the slot->state as there is already a acquire of it above
                        if(!has_seen_idle_[i] || seen_idle_state_[i]!=s){
                            seen_idle_state_[i] = s;
                            has_seen_idle_[i]=true;
                        }else if(slot->state.compare_exchange_strong(s, (epoch<<2)|STATE_DETACHING, std::memory_order_relaxed, std::memory_order_relaxed)){
                                detail::finish_teardown(header_, i, epoch);
                                reaped+=1;
                                has_seen_idle_[i] =false;
                                header_->reaped_count.fetch_add(1, std::memory_order_release);
                        }
                    }else{
                        has_seen_idle_[i] = false;continue;
                    }
                }
            }
            ofd_unlock(region_.fd(), REAPER_LOCK_OFFSET);
            return reaped;
        }   
    };

}
