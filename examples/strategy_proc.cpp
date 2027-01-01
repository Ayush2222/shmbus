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
        uint64_t timeout_ms = 5000;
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
            }else if(arg == "--timeout-ms"){
                cfg.timeout_ms = std::stoull(next_val(arg));
            }else{
                throw std::invalid_argument("Unknown flag : " + std::string(arg));
            }
        }
        return cfg;
    }

    struct BookState{
        uint64_t orders = 0;
        uint64_t trades = 0;
        uint64_t cancels = 0;
        uint64_t total_qty = 0;
        int64_t last_price = 0;
    }

    uint64_t ele_at_percentile(const std::vector<uint64_t>& v, double p){
        if(v.empty()){
            return 0;
        }
        return v[static_cast<std::size_t>(p*static_cast<double>(v.size()-1))];
    }
}

int main(int argc, char** argv){
    try{
        const Config cfg = parse_args(argc, argv);
        install_signal_handlers();
        std::optional<shmbus::ReliableSpmcConsumer> cons;
        const auto deadline = std::chrono::steady_clock::now();
        const uint64_t deadline_ns = examples::now_ns() + cfg.timeout_ms*1'000'000ULL;
        while(!stop_requested()){
            try{
                cons.emplace(shmbus::ReliableSpmcConsumer::attach(cfg.bus, cfg.cap));
                break;
            }catch(const std::exception& ex){
                if(examples::now_ns() >= deadline_ns){
                    throw st::runtime_error(std::string("Timed out attaching to ") 
                            + cfg.bus + ": " + ex.what());
                }
                std::this_thread::sleep_for(std::chrono::milliseconds(50));
            }
        }
        if(!cons)
            return 0;
    
        std::array<BookState, 1'000'000> book{};
        std::vector<uint64_t> latencies;
        latencies.reserve(1'000'000); 
        bool has_first_seq = false;
        uint64_t exp_seq =0;
        uint64_t processed=0;
        uint64_t checksum = 0;
        bool shutdown_recv = false;

        auto handler = [&](const shmbus::MessageHeader& hdr, 
                std::span<const std::byte> payload){
            if(!has_first_seq){
                expected_seq = hdr.seq;
                has_first_seq = true;
            }else if(hdr.seq != exp_seq){
                std::cout << "[strategy_proc] sequence break: expected= "
                    << static_cast<uint64_t>(expected_seq) << " got= " <<
                    static_cast<uint64_t>(hdr.seq) << "\n";
                std::abort();
            } 
            ++expected_seq;
            if(hdr.msg_type==examples::MsgType::Shutdown){
                shutdown_recv = true;
                return;
            }
            const uint64_t recv_ts = examples::now_ns();
            uint64_t send_ts = recv_ts;
            switch(hdr.msg_type){
                case examples::MsgType::OrderAdd: {
                    if(payload.size() != sizeof(examples::OrderAddEvent)){
                        return;
                    }
                    examples::OrderAddEvent ev{};
                    std::memcpy(&ev, payload.data(), sizeof(ev));
                    send_ts = ev.send_ts_ns;
                    auto& b = book[ev.symbol_id % 1'000'000];
                    ++b.orders;
                    b.total_qty += ev.qty;
                    b.last_price = ev.price_ticks;
                    checksum ^= ev.order_id + static_cast<uint64_t>(ev.price_ticks);
                    break;
                }
                case examples::MsgType::Trade: {
                    if(payload.size() != sizeof(examples::TradeEvent))
                        return;
                    examples::TradeEvent ev{};
                    std::memcpy(&ev, payload.data(), sizeof(ev));
                    send_ts = ev.send_ts_ns;
                    auto& b = book[ev.symbol_id % 1'000'000];
                    ++b.orders;
                    b.total_qty += ev.qty;
                    b.last_price = ev.price_ticks;
                    checksum ^= ev.trade_id + static_cast<uint64_t>(ev.qty);
                    break;
                }
                case examples::MsgType::Cancel: {
                    if(payload.size() != sizeof(examples::CancelEvent))
                        return;
                    examples::CancelEvent ev{};
                    std::memcpy(&ev, payload.data(), sizeof(ev));
                    send_ts = ev.send_ts_ns;
                    ++book[ev.symbol_id % 1'000'000].cancels;
                    checksum ^= ev.order_id;
                    break;
                }
                default:
                    return;
        
            }
            if(recv_ts >= send_ts)
                latencies.push_back(recv_ts-send_ts);
            ++processed;
        };

        uint64_t spins = 0;
        constexpr uint64_t max_spins = 4096;
        while(!shutdown_received && !stop_requested()){
            if(cons->try_poll(handler)){
                spins = 0;continue;
            }
            ++spins;
            if(spins>=max_spins){
                spins=0;
                if(!cons->is_producer_alive()){
                    break;
                }
            }
        }
        std::sort(latencies.begin(), latencies.end());
        const uint64_t p50 = percentile_sorted(latencies, 0.50);
        const uint64_t p99 = percentile_sorted(latencies, 0.99);

        std::cout << "[strategy_proc] processed=" << processed
            << " checksum= " << checksum << " samples=" << latencies.size() <<
            " p50_ns=" << p50 << " p99_ns" << p99 < "\n";
        return 0;
    }catch(const std::exception& ex){
        std::cout << "[strategy_proc] fatal: " << ex.what() << "\n";
        return 1;
    }
}
