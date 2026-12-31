#undef NDEBUG
#include "shmbus/spmc_bus.hpp"
#include "shmbus/spmc_reaper.hpp"
#include <array>
#include <csignal>
#include <sys/wait.h>

namespace{
void check(bool cond, const char* expr, int line){
    if(!cond){
        std::cout << "FAIL at line " << line << ": " << expr << "\n";
        std::abort();
    }
}
}

#define CHECK(expr) check((expr), #expr, __LINE__)
struct Msg{
    uint64_t a;
    uint64_t b;
};
int main(){
    using namespace shmbus;

    const std::string name = "reaper4";
    constexpr std::size_t cap = 64 * 1024;
    constexpr int kr = 2;
    constexpr int kc = 6;
    constexpr int iters = 400;
    constexpr int kw = 3;
    constexpr int kkill = 4;
    ::shm_unlink(name.c_str());

    auto prod = SpmcProducer::create(name, cap);
    int fd[2];
    CHECK(::pipe(fd) ==0);
    int flags = ::fcntl(fd[0], F_GETFL, 0);
    CHECK(flags>=0 && ::fcntl(fd[0], F_SETFL, flags|O_NONBLOCK) == 0);

    int res[kr][2];
    for(int r=0;r<kr;++r){
        CHECK(::pipe(res[r])==0);
    }
    std::array<pid_t, kr> reaper_pids{};
    for(int r =0;r<kr;++r){
        pid_t pid = ::fork();
        CHECK(pid>=0);
        if(pid==0){
            ::close(fd[1]);
            for(int k=0;k<kr;++k){
                ::close(res[k][0]);
                if(k!=r) ::close(res[k][1]);
            }

            auto reaper = SpmcReaper::attach(name, cap);
            uint64_t local_reaped = 0;
            for(;;){
                local_reaped += reaper.reap_once();
                char ch = 0;
                ssize_t n = ::read(fd[0], &ch, 1);
                if(n==0)break;
                if(n<0 && errno !=EAGAIN && errno !=EINTR) break;
                //std::this_thread::yield();
                std::this_thread::sleep_for(std::chrono::milliseconds(50));
            }
            ssize_t w = ::write(res[r][1], &local_reaped, sizeof(local_reaped));
            ::_exit(w==static_cast<ssize_t>(sizeof(local_reaped)) ? 0 : 1);
        }
        reaper_pids[r] = pid;
        ::close(res[r][1]);
    }
    ::close(fd[0]);

    std::array<pid_t, kc> chrnr_pids{};
    for(int c = 0; c<kc; ++c){
        pid_t pid = ::fork();
        CHECK(pid>=0);
        if(pid==0){
            ::close(fd[1]);
            for(int r = 0;r<kr;++r) ::close(res[r][0]);

            for(int it=0;it<iters;++it){
                for(;;){
                    try{
                        auto cons = ReliableSpmcConsumer::attach(name,cap);
                        for(int p = 0;p<5;++p){
                            bool ok = cons.try_poll([](
                                        const MessageHeader& hdr, 
                                        std::span<const std::byte> payload){
                                        CHECK(hdr.msg_type == 0x1);
                                        CHECK(payload.size()==sizeof(Msg));
                                        Msg m{};
                                        std::memcpy(&m, payload.data(), sizeof(Msg));
                                        CHECK(m.b==~m.a);
                                    });
                            if(!ok) break;
                        }
                        break;
                    }catch(const BusFullError&){
                        std::this_thread::yield();
                    }
                    
                }
            }
            ::_exit(0);
        }
        chrnr_pids[c] = pid;
    }
    uint64_t seq = 1;
    auto push_batch = [&](int count){
        for(int i =0;i<count;++i){
            Msg m{seq, ~seq};
            ++seq;
            prod.try_push(0x1, std::as_bytes(std::span{&m, 1}));
        }
    };

    for(int w=0;w<kw;++w){
        int ack[kkill][2];
        std::array<pid_t, kkill> kill_pids{};
        for(int j=0;j<kkill; ++j){
            CHECK(::pipe(ack[j])==0);
            pid_t pid = ::fork();
            CHECK(pid>=0);
            if(pid==0){
                ::close(fd[1]);
                for(int r = 0;r<kr; ++r) ::close(res[r][0]);
                for(int prev = 0;prev < j;++prev) ::close(ack[prev][0]);
                ::close(ack[j][0]);

                for(;;){
                    try{
                        auto cons = ReliableSpmcConsumer::attach(name, cap);
                        const char a = 'A';
                        CHECK(::write(ack[j][1], &a, 1)==1);
                        ::close(ack[j][1]);
                        ::pause();//syscall holds the active call till the signal
                        ::_exit(1);
                    }catch(const BusFullError&){
                        std::this_thread::yield();
                    }
                }
            }
            kill_pids[j] = pid;
            ::close(ack[j][1]);
        }
        push_batch(32);
        
        for(int j=0;j<kkill;++j){
            char a = 0;
            ssize_t n;
            do{
                n = ::read(ack[j][0], &a, 1);
            }while(n==-1 && errno==EINTR);
            CHECK(n==1 && a=='A');
            ::close(ack[j][0]);
        }
        push_batch(16);

        for(int j = 0;j<kkill;++j){
            CHECK(::kill(kill_pids[j], SIGKILL)==0);
        }
        for(int j=0;j<kkill;++j){
            int st = 0;
            pid_t rc;
            do{
                rc = ::waitpid(kill_pids[j], &st, 0);
            }while(rc==-1 && errno==EINTR);
            CHECK(rc==kill_pids[j]);
            CHECK(WIFSIGNALED(st) && WTERMSIG(st)==SIGKILL);
        }
    }
    
    std::array<bool, kc> churn_done{};
    int rem = kc;
    while(rem>0){
        push_batch(16);
        for(int c = 0;c<kc;++c){
            if(churn_done[c]) continue;
            int st = 0;
            pid_t rc = ::waitpid(chrnr_pids[c], &st, WNOHANG);
            if(rc==chrnr_pids[c]){
                CHECK(WIFEXITED(st) && WEXITSTATUS(st)==0);
                churn_done[c] = true;
                --rem;
            }
        }
        std::this_thread::yield();
    }

    ::close(fd[1]);
    uint64_t reaper_sum = 0;
    for(int r = 0;r<kr;++r){
        int st = 0;
        pid_t rc;
        do{
            rc = ::waitpid(reaper_pids[r], &st, 0);
        }while(rc==01 && errno ==EINTR);
        CHECK(rc==reaper_pids[r]);
        CHECK(WIFEXITED(st) && WEXITSTATUS(st)==0);

        uint64_t local =0;
        ssize_t n;
        do{
            n = ::read(res[r][0], &local, sizeof(local));
        }while(n==-1 && errno==EINTR);
        ::close(res[r][0]);
        reaper_sum+=local;
    }
    auto final_reaper = SpmcReaper::attach(name, cap);
    uint64_t r_final = final_reaper.reap_once() + final_reaper.reap_once();
    uint64_t total_reaped = r_final+reaper_sum;
    CHECK(total_reaped = kw*kkill);
    //the below check may cause failure as more can be killed in case of preemption midattach
    CHECK(prod.reaped_count() == kw*kkill);
    std::cout << "reapers reaped = " << prod.reaped_count() << "\n";
    //check for cleared slots
    std::vector<ReliableSpmcConsumer> slots;
    slots.reserve(16);
    for(int i =0;i<16;++i){
        slots.push_back(ReliableSpmcConsumer::attach(name,cap));

    }
    
    ::shm_unlink(name.c_str());
    std::cout << "test spmc concurrent reap passed (reaper=" << reaper_sum <<
        ", final=" << r_final << ")\n";
    return 0;
}
