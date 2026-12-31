#undef NDEBUG
#include "shmbus/spmc_bus.hpp"
#include <iostream>
#include <csignal>
#include <sys/wait.h>
namespace{
    void check(bool cond, const char* expr, int line){
        if(!cond){
            std::cout << "FAIL at line " << expr << ": " << line << "\n";
            std::abort();
        }
    }
#define CHECK(expr) check((expr), #expr, __LINE__);



void read_byte(int fd, char exp){
    char c = 0;
    ssize_t n;
    do{
        n = ::read(fd, &c, 1);
    }while(n==-1 && errno == EINTR);
    CHECK(n==1 && c==exp);
}
void write_byte(int fd, char c){
    ssize_t n;
    do{
        n = ::write(fd, &c, 1);
       }while(n==-1 && errno == EINTR);
    CHECK(n==1);
}

}

int main(){
    using namespace shmbus;
    const std::string name = "/shmbus_producer_crash";
    constexpr std::size_t cap  =64*1024;
    constexpr uint64_t kc = 100;

    int p_created[2], p_attached[2], p_pushed[2];
    CHECK(::pipe(p_created) == 0);
    CHECK(::pipe(p_attached) == 0);
    CHECK(::pipe(p_pushed) == 0);

    pid_t prod_pid = ::fork();
    CHECK(prod_pid>=0);
    if(prod_pid == 0){
        ::close(p_created[0]);
        ::close(p_attached[1]);
        ::close(p_pushed[0]);

        auto prod = SpmcProducer::create(name, cap);
        write_byte(p_created[1],'C');
        ::close(p_created[1]);

        read_byte(p_attached[0], 'A');
        ::close(p_attached[0]);

        for(uint64_t i = 0;i<kc;++i){
            CHECK(prod.try_push(0x1, std::as_bytes(std::span{&i, 1})));
        }

        write_byte(p_pushed[1], 'P');
        ::close(p_pushed[1]);
        ::pause(); //to hold the prod lock offset until the signal
        ::_exit(1);
    }
    ::close(p_created[1]);
    ::close(p_attached[0]);
    ::close(p_pushed[1]);

    read_byte(p_created[0], 'C');
    ::close(p_created[0]);

    auto rel = ReliableSpmcConsumer::attach(name, cap);
    auto be = BestEffortSpmcConsumer::attach(name, cap);
    CHECK(rel.is_producer_alive());
    CHECK(be.is_producer_alive());

    write_byte(p_attached[1], 'A');
    ::close(p_attached[1]);
    read_byte(p_pushed[0], 'P');
    ::close(p_pushed[0]);

    CHECK(rel.is_producer_alive());
    CHECK(be.is_producer_alive());
    CHECK(::kill(prod_pid, SIGKILL)==0);
    siginfo_t si{};
    int wrc;
    do{
        wrc = ::waitid(P_PID, static_cast<id_t>(prod_pid), &si, WEXITED | WNOWAIT);
        //WNOWAIT is used to not wait for the Z->Reaped
    }while(wrc==-1 && errno==EINTR);
    CHECK(wrc==0 && si.si_pid == prod_pid);
    
    CHECK(::kill(prod_pid, 0) == 0);

    CHECK(!rel.is_producer_alive());
    CHECK(!be.is_producer_alive());

    uint64_t rel_count = 0;
    while(rel.try_poll([&](const MessageHeader& hdr, std::span<const std::byte> payload){
                
                CHECK(hdr.msg_type == 0x1);
                CHECK(payload.size() == sizeof(uint64_t));
                uint64_t val = 0;
                std::memcpy(&val, payload.data(), sizeof(uint64_t));
                CHECK(val ==rel_count);
                rel_count++;


                })){}
    CHECK(rel_count ==kc);

    uint64_t be_count = 0;
    for(;;){
        PollStatus st = be.try_poll([&](const MessageHeader& hdr, std::span<const std::byte> payload){
            CHECK(hdr.msg_type == 0x1);
            CHECK(payload.size() == sizeof(uint64_t));
            uint64_t val = 0;
            std::memcpy(&val, payload.data(), sizeof(uint64_t));
            CHECK(val==be_count);//only because the prod does not overwrite kc<1024;
            ++be_count;
                });
        if(st==PollStatus::Empty) break;
        CHECK(st==PollStatus::Message);
    }
    CHECK(be_count = kc);

    int status = 0;
    pid_t rc;
    do{
        rc = ::waitpid(prod_pid, &status, 0);
    }while(rc==-1 && errno ==EINTR);
    CHECK(rc==prod_pid);
    CHECK(WIFSIGNALED(status) && WTERMSIG(status) == SIGKILL);

    ::shm_unlink(name.c_str());
    std::cout << "test spmc producer crash passed\n";
    return 0;
}
