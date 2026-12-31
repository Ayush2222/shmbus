#undef NDEBUG
#include "shmbus/spmc_bus.hpp"
#include "shmbus/spmc_reaper.hpp"
#include <errno.h>
#include <sys/wait.h>
#include <thread>
#include <csignal>
#include <iostream>
#include <string>
class SyncPipe{
    int fd[2];
    public:
    SyncPipe(){
        int x= ::pipe(fd);
        if(x){std::cout << "pipe not formed\n";}
    }
    bool expect_byte(char x){
        char sig = 0;
        ssize_t n;
        do{
            n = ::read(fd[0], &sig, 1);
        }while(n==-1 && errno==EINTR);
        return sig==x;
    }
    void send_byte(char x){
        ::write(fd[1], &x, 1);
    }
    ~SyncPipe(){
        if(fd[0]>=0) ::close(fd[0]);
        if(fd[1]>=0) ::close(fd[1]);
    }
};

void wait_until_zombie(pid_t pid){
    siginfo_t si{};
    waitid(P_PID, pid, &si, WEXITED | WNOWAIT);
    assert(si.si_pid == pid);
}

namespace{
void check(bool cond, const char* expr, int line){
    if(!cond){
        std::cout << "FAIL at line " << line << ": " << expr << "\n";
        std::abort();
    }
}
}

#define CHECK(expr) check((expr), #expr, __LINE__)

int main(){
    const std::string name{"/reaper3"};
    const std::size_t cap = 4096;
    shmbus::SpmcProducer prod = shmbus::SpmcProducer::create(name, cap);
    shmbus::SpmcReaper reaper = shmbus::SpmcReaper::attach(name, cap);
    uint64_t total_reaped = 0;
    uint64_t seq = 1;
    const int kc = 8;
    const int kw = 1000;
    for(int wave = 0; wave < kw;++wave){
        std::array<pid_t, kc> pids{};
        for(int j=0;j<kc;++j){
            pid_t pid = ::fork();
            CHECK(pid>=0);
            if(pid==0){
                for(;;){
                    try{
                        auto c  = shmbus::ReliableSpmcConsumer::attach(name, cap);
                        c.try_poll([](const shmbus::MessageHeader&, std::span<const std::byte>){});
                        
                    }catch(const shmbus::BusFullError&){
                        continue;
                    }
                }
            }
            pids[j] = pid;
        }
        for(int m = 0;m<20;++m){
            uint64_t val = seq++;
            prod.try_push(0x1, std::as_bytes(std::span{&val, 1}));
        }
        for(int j=0;j<kc; ++j){
            const long delay = (wave*37 + j*41)%301;
            std::this_thread::sleep_for(std::chrono::microseconds(delay));
            CHECK(::kill(pids[j], SIGKILL)==0);
        }
        for(int j = 0;j<kc;++j){
            int status = 0;
            pid_t rc = -1;
            do{
                rc = ::waitpid(pids[j], &status, 0);
            }while(rc==-1 && errno ==EINTR);
            CHECK(rc==pids[j]);
            CHECK(WIFSIGNALED(status) && WTERMSIG(status)==SIGKILL);
        }
        total_reaped+=reaper.reap_once();
        total_reaped+=reaper.reap_once();

        

    }
    CHECK(prod.reaped_count()==total_reaped);
    CHECK(total_reaped <= static_cast<uint64_t>(kw*kc));
    std::vector<shmbus::ReliableSpmcConsumer> consumers;

    consumers.reserve(16);
    for(int i =0;i<16;++i){
        consumers.push_back(shmbus::ReliableSpmcConsumer::attach(name,cap));
    }
    const uint64_t senitel = 0x452804853CCCAULL;
    CHECK(prod.try_push(0x1, std::as_bytes(std::span{&senitel, 1})));
    for(auto& c:consumers){
        uint64_t got = 0;
        bool polled = c.try_poll([&](const shmbus::MessageHeader& hdr, std::span<const std::byte> payload){
                    CHECK(hdr.msg_type == 0x1);
                    CHECK(payload.size()==sizeof(uint64_t));
                    std::memcpy(&got, payload.data(), sizeof(uint64_t));
                });
        CHECK(polled);
        CHECK(got==senitel);
    }
    ::shm_unlink(name.c_str());
    std::cout << "Test spmc mid op kills passed (reaped = " << total_reaped << " / " <<(kw * kc) << ")\n";
    return 0;


}































