#undef NDEBUG
#include "shmbus/spmc_bus.hpp"
#include "shmbus/spmc_reaper.hpp"

namespace{
    void check(bool cond, const char* expr, int line){
        if(!cond){
            std::cout << "FAIL at line " <<line <<": " << expr << '\n';
            std::abort();
        }
    }
    #define CHECK(expr) check((expr), #expr, __LINE__)

    struct Msg{
        uint64_t a;
        uint64_t b;
    };  

}

int main(){

    using namespace shmbus;
    const std::string name = "/reaper_5";
    constexpr std::size_t cap = 64*1024;
    constexpr int kr = 2;
    constexpr int kc = 8;
    constexpr int iters = 300;

    ::shm_unlink(name.c_str());
    auto prod = SpmcProducer::create(name, cap);

    std::atomic<bool> stop{false};
    std::atomic<uint64_t> total_reaped{0};

    std::thread prod_thread([&]() {
            uint64_t seq = 1;
            while(!stop.load()){
                Msg m{seq, ~seq};
                if(prod.try_push(0x1, std::as_bytes(std::span{&m, 1}))){
                    ++seq;
                }else{
                    std::this_thread::yield();
                }
            }
            });
    std::vector<std::thread> reapers;
    reapers.reserve(kr);
    for(int r = 0;r<kr;++r){
        reapers.emplace_back([&](){
                    auto reaper = SpmcReaper::attach(name, cap);
                    while(!stop.load()){
                        total_reaped +=reaper.reap_once();
                        std::this_thread::sleep_for(std::chrono::milliseconds(50));
                    }
                });
    }        
    std::vector<std::thread> consumers;
    consumers.reserve(kc);
    for(int c= 0;c<kc;++c){
        consumers.emplace_back([&](){
                    for(int iter =0;iter<iters;++iter){
                        for(;;){
                        try{
                            auto cons = ReliableSpmcConsumer::attach(name, cap);
                            for(int p =0;p<5;++p){
                                bool ok = cons.try_poll(
                                        [](const MessageHeader& hdr, 
                                            std::span<const std::byte> payload){
                                    CHECK(hdr.msg_type == 0x1);
                                    CHECK(payload.size() == sizeof(Msg));
                                    Msg m{};
                                    std::memcpy(&m, payload.data(), sizeof(Msg));
                                    CHECK(m.b == ~m.a);
                                });
                                if(!ok) break;
                            }
                            break;
                        }catch(const BusFullError&){
                            std::this_thread::yield();
                        }           
                    }
                    }
                });
        }
    for(auto& t: consumers) t.join();
    stop.store(true);
    prod_thread.join();
    for(auto& t:reapers) t.join();

    CHECK(total_reaped.load()==0);
    CHECK(prod.reaped_count() ==0);

    std::vector<ReliableSpmcConsumer> slots;
    slots.reserve(16);
    for(int i =0;i<16;i++){
        slots.push_back(ReliableSpmcConsumer::attach(name, cap));
    }
    
    ::shm_unlink(name.c_str());
    std::cout << "test spmc tsan churn passed\n";
    return 0;

    
}
