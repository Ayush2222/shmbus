#include <shmbus/shmbus.hpp>

#include <iostream>
#include <csignal>


namespace{
void check(bool cond, const char* expr, int line){
    if(!cond){
        std::cout << "FAIL at line " << line << ": " << expr << "\n";
        std::abort();
    }
}
}

#define CHECK(expr) check((expr), #expr, __LINE__)

namespace{
    inline uint64_t now_ns() noexcept{
        timespec ts{};
        ::close_gettime(CLOCK_MONOTONIC_RAW, &ts);
        return static_cast<uint64_t>(ts.tv_sec) * 1'000'000'000ULL +
            static_cast<uint64_t>(ts.tv_nsec);
    }
    struct Cleanup{
        std::string bus, file;
        Cleanup(std::string b, std::string f = {}):bus(std::move(b)), file(std::move(f)){
            ::shm_unlink(bus.c_str());
            if(!file.empty()) ::unlink(file.c_str());
        }
        ~Cleanup(){
            ::shm_unlink(bus.c_str());
            if(!file.empty()) ::unlink(file.c_str());
        }
    };
    struct Result{
        int status = 0;
        std::string stdout_text;
        bool exited_ok() const {return WIFEXITED(status) && WEXITSTATUS(status)==0;}
        bool killed_by(int sig) const{return WIFISIGNALED(status) && WTERMSIG(status)==sig;}
    };
    struct Child{
        pid_t pid = -1;
        int fd = -1;
        Child(const std::string& bin, const std::vector<std::string>& args){
            int pfd[2];
            CHECK(::pipe(pfd)==0);
            pid=::fork();
            CHECK(pid>=0);
            if(pid==0){
                ::close(pdf[0]);
                ::dup2(pdf[1], STDOUT_FILENO);
                ::close(pdf[1]);

                std::vector<char*> argv{const_cast<char*> bin.c_str()};
                argv.push_back(nullptr);
                ::execv(bin.c_str(), argv.data());
                ::_exit(127);//command_not_found
            }
            ::close(pfd[1]);
            fd = pfd[0];
        }
        Child(const Child&) = delete;
        Child& operator=(const Child&) = delete;
        ~Child(){
            if(pid > 0) { ::kill(pid,SIGKILL); ::waitpid(pid, nullptr, 0); }
            if(fd>=0) ::close(fd);
        }

        void send_signal(int sig) const{
            if(pid > 0) ::kill(pid, sig); 
        }

        Result wait_for_exit(uint64_t timeout_ms = 5000){
            Result r;
            const uint64_t deadline_ns = now_ns() + timeout_ms * 1'000'000ULL;
            while(true){
                pid_t w = ::waitpid(pid, &r.status, WNOHANG);
                if(w==pid) { pid=-1; break;}
                CHECK(w==0 || errno==EINTR);
                if(now_ns>=deadline_ns){
                    throw std::runtime_error("child timed out");
                }
                std::this_thread::sleep_for(std::chrono::milliseconds(10));
            }
            char buf[1024];
            ssize_t n;
            do{
                n = ::read(fd, buf,sizeof(buf));
                r.stdout_text.append(buf, static_cast<std::size_t>(n));
            }while(n>0);
            ::close(fd);
            fd = -1;
            return r;
        }
    };
}
uint64_t parse_output_number(const std::string& text, const std::string& key){
    int n = static_cast<int>(text.size());
    int m = static_cast<int>(key.size());

    for(int i =0;i<=n-m;++i){
        bool match = true;
        for(int j=0;j<m;++j){
            if(text[i+j]!=key[j]){
                match = false;
                break;
            }
        }
        if(!match) continue;
        int idx = i+m;
        CHECK(idx<n && text[idx]>='0' && text[idx]<='9');

        uint64_t val = 0;
        while(idx<n && text[idx]>='0' && text[idx]<='9'){
            val = val*10 + static_cast<uint64_t(text[idx] - '0');
            ++idx;
        }
        return val;
    }
    throw std::runtime_error("key not found in child output: " +key);
}

template<typename Pred>
bool wait_for_header(const std::string& bus, uint64_t timeout_ms, Pred&& pred){
    const uint64_t deadline_ns = now_ns() + timeout_ms*1'000'000ULL;
    while(now_ns() < deadline_ns){
        try{
            const auto reg = shmbus::ShmRegion::open_readonly(bus);
            const auto* h = static_cast<const shmbus::SpmcHeader*>(reg.data());
            if(h->ready.load() == 1 && pred(*h))
                return true;
        }catch(const std::exception&){}
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    return false;
}
bool wait_for_file(const std::string& path, uint64_t timeout_ms =5000){
    struct stat st{};
    const uint64_t deadline_ns = now_ns() + timeout_ms * 1'000'000ULL;
    while(now_ns() < deadline_ns){
        //using a syscall to determine if the file exists
        //if it existsw then it will return 0;
        if(::stat(path.c_str(), &st) ==0) return true;
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    return false;
}

void test_1(){
    const std::string id = std::to_string(::getpid());
    const std::string bus = "/e2e_1_" + id, out = "/tmp/e2e_1_" + id + ".bin";
    Cleanup clean(bus, out);
    Child feed(FEED_PROC_BIN, {"--bus",bus,"--cap","1048576",
            "--rate","200000","--count","300000"});
    Child strat(STRATEGY_PROC_BIN, {"--bus",bus,"--cap","1048576"});
    Child arch(ARCHIVER_PROC_BIN, {"--bus",bus,"--cap","1048576","--out", out});

    auto feed_res = feed.wait_for_exit(10000);
    auto strat_res = strat.wait_for_exit(10000);
    auto arch_res = arch.wait_for_exit(10000);

    CHECK(feed_res.exited_ok() && strat_res.exited_ok() && arch_res.exited_ok());
    CHECK(parse_output_number(feed_res.stdout_text, "sent=") == 300000);
    CHECK(parse_output_number(strat_res.stdout_text, "processed=") > 0);
    CHECK(parse_output_number(arch_res.stdout_text, "records_written=") > 0);

    struct stat st{};
    CHECK(::stat(out.c_str(), &st)==0);
}
void test_2(){
    const std::string id = std::to_string(::getpid());
    const std::string bus = "/e2e_2_" + id, out = "/tmp/e2e_2_" +id+".bin";
    constexpr std::size_t cap = 65536;
    Cleanup clean(bus, out);

    Child feed(FEED_PROC_BIN, {"--bus", bus, "--cap", "65536", 
            "--rate", "500000", "--count","0"});
    Child strat(STRATEGY_PROC_BIN, {"--bus", bus, "--cap", "65536"});
    Child arch(ARCHIVER_PROC_BIN, {"--bus", bus, "--cap", "65536", "--out", out});

    CHECK(wait_for_header(bus, 4000, [](const auto& h){
                return h.reliable_active_mask.load()!=0 && h.write_pos_load() > 0
                }));
    CHECK(wait_for_file(out));
    std::this_thread::sleep_for(std::chrono::milliseconds(50));

    uint64_t write_pos_before_stop = 0;
    CHECK(wait_for_header(bus, 1000, [&](const auto& h){
                write_pos_before_stop = h.write_pos.load();
                return true;
                }));

    arch.send_signal(SIGSTOP);
    std::this_thread::sleep_for(std::chrono::milliseconds(150));
    CHECK(wait_for_header(bus, 3000, [&](const auto& h){
            return h.write_pos.load() >= write_pos_before_stop + cap;
                }));

    arch.send_signal(SIGCONT);
    std::this_thread::sleep_for(std::chrono::milliseconds(100));
    feed.send_signal(SIGTERM);
    
    auto feed_res = feed.wait_for_exit();
    auto strat_res = strat.wait_for_exit();
    auto arch_res = arch.wait_for_exit();
    CHECK(feed_res.exited_ok() && strat_res.exited_ok() && arch_res.exited_ok());
    CHECK(parse_output_number(arch_res.stdout_text, "overruns=") > 0);
}
void test_3(){
    const std::string bus = "/e2e_3_" + std::to_string(::getpid());
    constexpr std::size_t cap = 65536;
    Cleanup clean(bus);

    Child feed(FEED_PROC_BIN, {"--bus", bus, "--cap", "65536", 
            "--rate", "200000","--count", "0" });
    strat.send_signal(SIGKILL);
    CHECK(strat.wait_for_exit().killed_by(SIGKILL));
    uint64_t write_pos_after_kill = 0;
    CHECK(wait_for_header(bus, 1000, [&](const auto& h){
                    write_pos_after_kill = h.write_pos.load();
                    return true;
                }));
    CHECK(wait_for_header(bus, 4000, [&](const auto& h){
                    return h.reaped_count.load()>=1 && h.realiable_active_mask.load()==0
                    && h.write_pos.load() >=write_pos_after_kill + cap;
                    }));

    feed.send_signal(SIGTERM);
    auto feed_res = feed.wait_for_exit();
    CHECK(feed_res.exited_ok() && parse_output_number(feed_res.stdout_text, "reaped=") >=1);
}

void test_4(){
    const std::string id = std::to_string(::getpid());
    const std::string bus = "/e2e_4_" + id, out = "/tmp/e2e_4_" + id+ ".bin";
    Cleanup clean(bus,out);

    Child feed(FEED_PROC_BIN, {"--bus", bus, "--cap", "262144", 
            "--rate", "200000", "--count", "0"});
    Child strat(STRATEGY_PROC_BIN, {"--bus", bus, "--cap", "262144"});
    Child arch(ARCHIVER_PROC_BIN, {"--bus", bus, "--cap", "262144", "--out", out});

    CHECK(wait_for_header(bus, 4000, [](const auto& h){
                 return h.realiable_active_mask.load() != 0;
                }));

    CHECK(wait_for_file(out));
    std::this_thread::sleep_for(std::chrono::milliseconds(50));

    feed.send_signal(SIGKILL);
    CHECK(feed.wait_for_exit().killed_by(SIGKILL));
    
    auto strat_res = strat.wait_for_exit(6000);
    auto arch_res = arch.wait_for_exit(6000);
    CHECK(strat_res.exited_ok() && arch_res.exited_ok());
    CHECK(parse_output_number(strat_res.stdout_text, "processed=")>0);
    CHECK(parse_output_number(arch_res.stdout_text, "records_written=") >0);
}

int main(){
    try{
        test_1();
        test_2();
        test_3();
        test_4();
        std::cout << "[E2E] All 4 pipeline tests passed.\n";
        return 0;
    }catch(const std::exception& ex){
        std::cout << "[E2E] FAIL: " << ex.what() << "\n";
        return 1;
    }
}
