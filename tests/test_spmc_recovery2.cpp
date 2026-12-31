#include "shmbus/spmc_reaper.hpp"
#include "shmbus/spmc_bus.hpp"

#include <iostream>
#include <csignal>
#include <sys/wait.h>
#include <unistd.h>
#include <thread>
void f(size_t cap){
    try{
        shmbus::ReliableSpmcConsumer cons = shmbus::ReliableSpmcConsumer::attach("/reaper_2", cap);
        std::this_thread::sleep_for(std::chrono::milliseconds(500));
    }catch(const shmbus::BusFullError& e){
        std::cout << e.what() << "\n";
    }

    //std::this_thread::sleep_for(std::chrono::milliseconds(50));
}

int main(){
    int cap=1024;
    constexpr int k =16;
    int writers[k];
    int pids[k];
    for(int i =0;i<k;i++){
        int ready_pipe[2];
        bool x = ::pipe(ready_pipe);
        if(x){std::cout << "pipe not formed\n"; return 1;}
        writers[i] = ready_pipe[1];
        pid_t pid = fork();
        if(pid==0){
            ::close(ready_pipe[1]);
            char sig = 0;
            ssize_t n;
            do{
                n = ::read(ready_pipe[0], &sig, 1);
            }while(n==-1 && errno==EINTR);
            ::close(ready_pipe[0]);
            f(cap);
            _exit(0);
        }
        ::close(ready_pipe[0]);
        pids[i]= pid;
    }
    std::atomic<bool> done{false};
    auto g = [&](){
        shmbus::SpmcReaper reaper = shmbus::SpmcReaper::attach("/reaper_2", cap);
        while(!done){
            reaper.reap_once();
            std::this_thread::sleep_for(std::chrono::milliseconds(5));
        } 
    };

    shmbus::SpmcProducer prod = shmbus::SpmcProducer::create("/reaper_2", cap);
    //std::thread t1(g);
    const char ok = 1;
    for(int i =0;i<k;i++)
        ::write(writers[i], &ok, 1);
    for(int i =0;i<k;i++){
        ::close(writers[i]);
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(2));
    kill(pids[0], SIGKILL);
    kill(pids[1],SIGKILL);
    kill(pids[2],SIGKILL);
    kill(pids[3],SIGKILL);

    for(int i =0;i<4;++i){
        siginfo_t si{};
        while(::waitid(P_PID, static_cast<id_t>(pids[i]), &si, WEXITED | WNOWAIT) == -1 && errno == EINTR){}
    }

    //std::this_thread::sleep_for(std::chrono::milliseconds(10));
    shmbus::SpmcReaper reaper = shmbus::SpmcReaper::attach("/reaper_2", cap);
    int x1 = reaper.reap_once();
    int x2 = reaper.reap_once();
    std::cout << x1+x2 << "\n";
    done = true;
    
    std::vector<shmbus::ReliableSpmcConsumer> rep;
    for (int i = 0; i < 4; ++i) {
        rep.push_back(shmbus::ReliableSpmcConsumer::attach("/reaper_2", cap));
    }
    bool threw_full_again = false;
    try {
        auto extra = shmbus::ReliableSpmcConsumer::attach("/reaper_2", cap);
        (void)extra;
    } catch (const shmbus::BusFullError&) {
        threw_full_again = true;
        std::cout << "bus should be full again after 4 replacements\n";
    }
    //assert(threw_full_again && "bus should be full again after 4 replacements");
//    t1.join();
    
    for(int i=0;i<k;i++){
        waitpid(pids[i], nullptr, 0);
    }
    ::shm_unlink("/reaper_2");
    return 0;
}
