#include "shmbus/spmc_bus.hpp"
#include "shmbus/spmc_reaper.hpp"
#include <csignal>
#include <iostream>
#include <sys/wait.h>
#include <unistd.h>

void f(size_t cap){
    shmbus::ReliableSpmcConsumer cons = shmbus::ReliableSpmcConsumer::attach("/reap_test1", cap);
    auto g = [](shmbus::MessageHeader hdr, std::span<const std::byte> sp){
        long long x = 0;
        for(size_t i = 0; i< sp.size();++i){
            x ^= std::to_integer<long long>(sp[i]);
        }  
        //std::cout << x << "\n";//just for testing i know this will cause lag in the consumer
    };


    while(1){
        cons.try_poll(g);
    }
}

int main(){
    int ready_pipe[2];
    bool x = ::pipe(ready_pipe);
    if(x){std::cout << "pipe not formed\n"; return 1;}

    size_t cap = 256;

    pid_t pid = fork();
    if(pid<0){
        std::cout << "Fork Failed\n";
        return 1;
    }
    if(pid==0){
        ::close(ready_pipe[1]);
        char sig = 0;
        ssize_t n;
        do{
            n = :: read(ready_pipe[0], &sig, 1);
        }while(n==-1 && errno == EINTR);
        ::close(ready_pipe[0]);
        f(cap);    
        _exit(0);
           
    }else{
        int ready_pipe2[2];
        bool x = ::pipe(ready_pipe2);
        if(x){std::cout << "pipe not formed\n"; return 1;}
        pid_t pid2 = fork();
        if(pid2<0){
            std::cout << "Fork Failed\n";
            return 1;
        }
        if(pid2==0){
            ::close(ready_pipe[1]);
            ::close(ready_pipe[0]);
            ::close(ready_pipe2[1]);
            
            char sig = 0;
            ssize_t n;
            do{
                n = :: read(ready_pipe2[0], &sig, 1);
            }while(n==-1 && errno == EINTR);
            ::close(ready_pipe2[0]);
              
            f(cap);
            _exit(0);

        }else{
            ::close(ready_pipe[0]);
            shmbus::SpmcProducer prod = shmbus::SpmcProducer::create("/reap_test1", cap);
            const char ok = 1;
            ssize_t n = ::write(ready_pipe[1], &ok, 1);
            const char ok2 = 1;
            ssize_t n2 = ::write(ready_pipe2[1], &ok2,1);
            ::close(ready_pipe[1]);
            ::close(ready_pipe2[1]);
            
            std::atomic<bool> stop_reaper{false}; 
            auto rep = [&](){
                shmbus::SpmcReaper reaper = shmbus::SpmcReaper::attach("/reap_test1", cap);
                while(!stop_reaper.load() && !(prod.reaped_count()==2)){
                    reaper.reap_once();
                    std::this_thread::sleep_for(std::chrono::milliseconds(5));
                }
            };
            std::thread t1(rep);

            char buffer[96];
            for(int i =0;i<96;++i){
                buffer[i] = (char)i;
            }
            for(int i =0;i<10000;i++){
                while(!prod.try_push(0x1, std::as_bytes(std::span(buffer, i%96))));    
            }
            
            std::cout <<"sending SIGKILL to consumer1\n";
            kill(pid, SIGKILL);

            for(int i =0;i<20000;i++){
                while(!prod.try_push(0x1, std::as_bytes(std::span(buffer, i%96))));
            }
            std::cout << prod.reaped_count() << "\n"; 
            kill(pid2, SIGKILL);
//            t1.join();
            std::cout << prod.reaped_count() << "\n";
            int st1 = 0,st2=0;
            waitpid(pid, &st1,  0);
            waitpid(pid2, &st2,  0);
            std::cout << prod.reaped_count() << "\n";
            stop_reaper.store(true);
            t1.join();
            std::cout << "c1 sig=" << (WIFSIGNALED(st1) ? WTERMSIG(st1) : -1)
          << " c2 sig=" << (WIFSIGNALED(st2) ? WTERMSIG(st2) : -1) << "\n";
        }
    }
    return 0;
}
