#pragma once
#include <sys/mman.h>
#include <fcntl.h>
#include <sys/stat.h>
#include <string>
#include <cerrno>
#include <utility>
#include <system_error>
#include <cstddef>
#include <unistd.h>
namespace shmbus{
class ShmRegion{
private:
    void* addr_;
    std::size_t size_;
    std::string name_;
    bool owner_;
    int fd_;
    ShmRegion(void* addr, std::size_t size, std::string name, bool owner, int fd) noexcept:
        addr_{addr}, size_{size}, name_{std::move(name)}, owner_{owner},fd_{fd}
    {}

public:
    static void errExit(const std::string& err, const int errno_ = errno){
        throw std::system_error(errno_, std::generic_category(), err);
    }

    static ShmRegion create(const std::string& name, std::size_t size){
        int fd = shm_open(name.c_str(), O_CREAT | O_EXCL | O_RDWR, 0666);
        if(fd == -1){
            errExit("shm_open failed");
        }
        if(ftruncate(fd, size)==-1){
            int saved_errno = errno;
            if(close(fd) == -1){
                //errExit("ftruncate failed and close fd failed");
            }
            if(shm_unlink(name.c_str()) == -1){
                errExit("ftruncate failed and shm_unlink failed");
            }
            errExit("ftruncate failed", saved_errno);
        }
        void* addr = mmap(nullptr, size, PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
        if(addr == MAP_FAILED){
            int saved_errno = errno;
            if(close(fd) == -1){
                //errExit("mmap failed and close fd failed");
            }
            if(shm_unlink(name.c_str()) == -1){
                errExit("mmap failed and shm_unlink failed");
            }
            errExit("mmap failed", saved_errno);
        }
        //if(close(fd) == -1){
        //    errExit("close fd");
        //}
        //retaining fd for file locking and reaping dead ReliableSpmcConsumers
        return ShmRegion(addr, size, name, true, fd);
    }       
    static ShmRegion open(const std::string& name, std::size_t size){
        int fd = shm_open(name.c_str(), O_RDWR, 0666);
        if(fd == -1){
            errExit("shm_open failed");
        }
        struct stat buf{};
        if(fstat(fd, &buf) == -1){
            int saved_errno = errno;
            close(fd);
            errExit("fstat failed", saved_errno);
        }
        if(static_cast<std::size_t>(buf.st_size) < size){
            close(fd);
            throw std::runtime_error("Wrong size argument for the corresponding region");
        }
        void* addr = mmap(nullptr, size, PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
        if(addr == MAP_FAILED){
            int saved_errno = errno;
            if(close(fd) == -1){
                //errExit("mmap failed and close fd failed");
            }
            errExit("mmap failed", saved_errno);
        }
        //if(close(fd) == -1){
        //    errExit("close fd");
        //} 
        return ShmRegion(addr, size, name, false, fd);
    }

    static ShmRegion open_readonly(const std::string& name){
        int fd = shm_open(name.c_str(), O_RDONLY, 0666);
        if(fd == -1){
            errExit("shm_open failed");
        }
        struct stat buf{};
        if(fstat(fd, &buf) == -1){
            int saved_errno = errno;
            close(fd);
            errExit("fstat failed", saved_errno);
        }
       
        void* addr = mmap(nullptr, static_cast<size_t>(buf.st_size), PROT_READ, MAP_SHARED, fd, 0);
        if(addr == MAP_FAILED){
            int saved_errno = errno;
            if(close(fd) == -1){
                //errExit("mmap failed and close fd failed");
            }
            errExit("mmap failed", saved_errno);
        }
        return ShmRegion(addr, size, name, false, fd);

    }

    [[nodiscard]] void* data() const noexcept{
        return addr_;
    }
    [[nodiscard]] const std::string& name() const noexcept{
        return name_;
    }
    [[nodiscard]] std::size_t size() const noexcept{
        return size_;
    }
    [[nodiscard]] int fd() const noexcept{
        return fd_;
    }

    ~ShmRegion(){
        if(addr_!=nullptr)
        {
            munmap(addr_, size_);
        }
        if(fd_>=0) close(fd_);
        if(owner_ && shm_unlink(name_.c_str())==-1){}
    }
    ShmRegion(const ShmRegion&)=delete;
    ShmRegion& operator=(const ShmRegion&)=delete;


    ShmRegion(ShmRegion&& shm_reg) noexcept: 
        addr_{std::exchange(shm_reg.addr_, nullptr)},  
        size_{std::exchange(shm_reg.size_,0)}, 
        name_{std::move(shm_reg.name_)},
        owner_{std::exchange(shm_reg.owner_, false)},
        fd_{std::exchange(shm_reg.fd_, -1)}
        {}
    ShmRegion& operator=(ShmRegion&& shm_reg) noexcept{
        if(this!=&shm_reg){
            if(addr_!=nullptr && munmap(addr_, size_)==-1){
                //errExit("munmap failed in operator=");
            }   
            if(owner_ && shm_unlink(name_.c_str())==-1){
                //errExit("shm_unlink failed in operator=");
            }
            if(owner_)
                shm_unlink(name_.c_str());
            if(fd_>=0) close(fd_);
            name_ = std::move(shm_reg.name_);
            addr_ = std::exchange(shm_reg.addr_, nullptr);
            size_ = std::exchange(shm_reg.size_, 0);
            owner_ = std::exchange(shm_reg.owner_, false);
            fd_ = std::exchange(shm_reg.fd_, -1);
        }
        return *this;
    }

};
}
