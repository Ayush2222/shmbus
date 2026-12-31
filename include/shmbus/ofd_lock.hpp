#pragma once
#include "fcntl.h"
#include <cerrno>
#include <sys/types.h>
#include <cstdint>
#include "config.hpp"
namespace shmbus{
    constexpr off_t PRODUCER_LOCK_OFFSET = 0;
    constexpr off_t REAPER_LOCK_OFFSET = 1;
    constexpr off_t slot_lock_offset(int idx,uint64_t epoch) noexcept {
        return static_cast<off_t>
            (2ULL + epoch * static_cast<uint64_t>(MAX_CONSUMERS)+static_cast<uint64_t>(idx));
    }

    inline int fcntl_retry(int fd, int cmd, struct flock* fl) noexcept{
        int rc;
        do{
            rc = fcntl(fd, cmd, fl);
        }while(rc==-1 && errno==EINTR);
        return rc;
    }

    inline bool ofd_try_lock(int fd, off_t offset) noexcept{
        if(fd<0) return false;
        struct flock lock{};
        lock.l_type = F_WRLCK;
        lock.l_whence = SEEK_SET;
        lock.l_start = offset;
        lock.l_len = 1;
        lock.l_pid = 0;
        int res = fcntl_retry(fd, F_OFD_SETLK, &lock);
        if(res==-1){
            //if(errno==EAGAIN || errno==EACCES){
                return false;
            //}
        }
        return true;
    }    
    inline void ofd_unlock(int fd, off_t offset) noexcept{
        if(fd<0) return;        
        struct flock lock{};
        lock.l_type = F_UNLCK;
        lock.l_whence = SEEK_SET;
        lock.l_start = offset;
        lock.l_len = 1;
        lock.l_pid = 0;

        fcntl_retry(fd, F_OFD_SETLK, &lock);
    }
    inline bool ofd_is_locked(int fd, off_t offset) noexcept{

        if(fd<0) return false;
        struct flock lock{};
        lock.l_type = F_RDLCK;
        lock.l_whence = SEEK_SET;
        lock.l_start = offset;
        lock.l_len = 1;
        lock.l_pid = 0;

        int res = fcntl_retry(fd, F_OFD_GETLK, &lock);
        if(res==0)return lock.l_type!=F_UNLCK;
        return false;
    }   

}

