#include "common_events.hpp"
#include <shmbus/shmbus.hpp>
#include <csignal>
#include <iostream>
#include <thread>

namespace {
    std::atomic<bool> g_stop{false};
    static_assert(std::atomic<bool>::is_always_lock_free);

    void handle_signal(int) noexcept{
        g_stop.store(true,std::memory_order_relaxed);
    }
    
    inline bool stop_requested() noexcept{
        return g_stop.load(std::memory_order_relaxed);
    }

    void intall_signal_handlers(){
        struct sigaction sa{};
        sa.sa_handler = handle_signal;
        sigemptyset(&sa.sa_mask);
        sa.sa_flags = 0;
        ::sigaction(SIGINT, &sa, nullptr);
        ::sigaction(SIGTERM, &sa, nullptr);
    }

    struct Config{
        std::string bus = "/market_feed";
        std::size_t cap = 1<<22;
        uint64_t rate = 200000; //unpaced=0;
        uint64_t count = 0;
    };
    Config parse_args(int argc, char** argv){
        Config cfg;
        for(int i =1;i<argc;++i){
            std::string_view arg = argv[i];
            auto next_val = [&](std::string_view flag) -> const char*{
                if(i+1 >= argc){
                    throw std::invalid_argument("Missing value for " + std::string(flag));
                }
                return argv[++i];
            }
            if(arg=="--bus"){
                cfg.bus = next_val(arg);
            }else if(arg=="--cap"){
                cfg.cap = std::stoull(next_val(arg));
            }else if(arg == "--rate"){
                cfg.rate = std::stoull(next_val(arg));
            }else if(arg=="--count"){
                cfg.count = std::stoul(next_val(arg));
            }else{
                throw std::invalid_argument("Unknown flag : " + std::string(arg));
            }
        }
        return cfg;
    }
}

int main(int argc, char** argv){
    try{
        const Config cfg = parse_args(argc, argv);
        install_signal_handlers();

        auto prod = shmbus::SpmcProducer::create(cfg.bus, cfg.cap);

        std::atomic<bool> stop_reaper{false};
        std::thread reaper([bus = cfg.bus, cap = cfg.cap, &stop_reaper](){
                try{
                auto reaper = shmbus::SpmcReaper::attach(bus, cap);
                while(!stop_reaper.load(std::memory_order_relaxed)){
                    reaper.reap_once();
                    std::this_thread::sleep_for(std::chrono::milliseconds(10));
                }catch(const std::exception& e){
                    std::cout << "[feed_proc] reaper_error: " << ex.what() << '\n';
                }
                });
        const uint64_t interval_ns = cfg.rate==0 ? 0 : 1'000'000'000ULL / cfg.rate;
        uint64_t next_send_ns = examples::now_ns();
        uint64_t sent = 0;
        uint64_t backpressure_stalls = 0;
        
        auto publish_payload = [&](uint16_t type, const void* data, std::size_t len){
            while(!stop_requested()){
                if(auto slot = prod.try_reserve(type, len)){
                    if(len>0){
                        std::memcpy(slot->data(), data, len);
                    }
                    prod.commit();
                    return true;
                }
                ++backpressure_stalls;
                std::this_thread::yield();;

            }
            return false;
        };

        while(!stop_requested() && (cfg.count == 0 || send< cfg.count)){
            if(interval_ns>0){
                    while(!stop_requested() && examples::now_ns() < next_send_ns);
                    if(stop_reqeuested())
                        break;
            }
            const uint64_t ts = examples::now_ns();
            const uint32_t sym = static_cast<uint32_t>(sent%1'000'000);
            bool ok = false;

            if((sent & 1ULL)==0){
                examples::OrderAddEvent ev{
                    .send_ts_ns = ts,
                    .order_id= sent_1,
                    .symbol_id = sym,
                    .qty = static_cast<uint32_t>((sent%100) + 1),
                    .price_ticks = 1'000'000 + static_cast<int64_t>(sym*100 + (sent%50)),
                    .side = static_cast<uint8_t>((sent%7)&1ULL),
                }
                ok = publish_payload(examples::MsgType::OrderAdd, &ev, sizeof(ev));
            }
            else if((sent &3ULL) ==1){
                examples::TradeEvent ev{
                    .send_ts_ns = ts,
                    .trade_id = sent+1,
                    .symbol_id = sym,
                    .qty = static_cast<uint32_t>((sent%50)+1),
                    .price_ticks = 1'000'000 + static_cast<int64_t>(sym*100 + (sent%50)),
                };
                ok = publish_payload(examples::MsgType::Trade, &ev, sizeof(ev));
            }else{
                examples::CancelEvent ev{
                    .send_ts_ns = ts,
                    .order_id = sent,
                    .symbol_id = sym,
                };
                ok = publish_payload(examples::MsgType::Cancel, &ev, sizeof(ev));
            }
            if(!ok)
                break;
            ++sent;
            if(interval_ns>0){
                next_send_ns += interval_ns;
            }
        }
        const uint64_t shutdown_deadline = examples::now_ns() + 200'000'000ULL;
        while(examples::now_ns() < shutdown_deadline){
            if(auto slot = prod.try_reserve(examples::MsgType::Shutdown, 0)){
                prod.commit();
                break;
            }
            std::this_thread::yield();
        }  
    }catch(const std::exception& ex){
        std::cout << "[feed_proc] fatal: " << ex.what() << "\n";
        return 1;
    }
}
