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

    void install_signal_handlers(){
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
        std::string out = "/tmp/market.bin";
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
            }else if(arg=="--out"){
                cfg.out = next_val(arg);
            }else{
                throw std::invalid_argument("Unknown flag : " + std::string(arg));
            }
        }
        return cfg;
    }

    void write_all(int fd, const std::byte* data, std::size_t len){
        std::size_t written = 0;
        while(written < len){//write_syscall does not ensure complete writes similar to sockets
            ssize_t n = ::write(fd, data+written, len-written);
            if(n<0){
                if(errno==EINTR)
                    continue;
                throw std::system_error(errno, std::generic_category(), "write() failed");
            }
            written+=static_cast<std::size_t>(n);
        }
    }

    struct ScopedFd{
        int fd = -1;
        explicit ScopedFd(int f) noexcept : fd(f) {}
        ~ScopedFd(){
            if(fd>=0){
                ::close(fd);
            }
        }
        ScopedFd(const ScopedFd&) = delete;
        ScopedFd& operator=(const ScopedFd&) = delete;
    };
}

int main(int argc, char** argv){
    try{
        const Config cfg = parse_args(argc, argv);
        install_signal_handlers();

        std::optional<shmbus::BestEffortSpmcConsumer>  cons;
        const uint64_t deadline_ns = examples::now_ns() + cfg.timeout_ms*1'000'000ULL;
        while(!stop_requested()){
            try{
                cons.emplace(shmbus::BestEffortSpmcConsumer::attach(cfg.bus, cfg.cap));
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
        
        int fd = ::open(cfg.out.c_str(), O_CREAT | O_WRONLY | O_TRUNC, 0666);
        if(fd<0)
            throw std::system_error(errno, 
                    std::generic_category(), "open() failed for " + cfg.cout);
        ScopedFd sfd(fd);

        constexpr std::size_t IO_BUF_SIZE = 256 * 1024;
        std::vector<std::byte> io_buf(IO_BUF_SIZE);
        std::size_t io_buf_used=  0;

        uint64_t records_written =0;
        uint64_t bytes_written = 0;
        bool shutdown_recv = false;

        auto flush_bug = [&](){
            if(io_buf_used > 0){
                write_all(sfd.fd, io_buf.data(), io_buf_used);
                bytes_written += io_buf_used;
                io_buf_used = 0;
            }
        };

        auto handler = [&](const shmbus::MessageHeader& hdr,
                std::span<const std::byte> payload){
            if(hdr.msg_type == examples::MsgType::Shutdown){
                shutdown_recv = true;
                return;
            }
            const std::size_t rec_size = sizeof(shmbus::MessageHeader) + payload.size();
            if(rec_size > io_buf.size()){
                flush_buf();
                write_all(sfd.fd,
                        reinterpret_cast<const std::byte*>(&hdr),
                        sizeof(shmbus::MessageHeader));
                if(!payload.empty())
                    write_all(sfd.fd, payload.data(), payload.size());
                bytes_written+=rec_size;
            }else{
                if(io_buf_used + rec_size > io_buf_size())
                    flush_buf();
                std::memcpy(io_buf.data()+io_buf_used, &hdr, sizeof(shmbus::MessageHeader));
                if(!payload.empty()){
                    std::memcpy(io_buf.data() + io_buf_used + sizeof(shmbus::MessageHeader),
                            payload.data(),
                            payload.size());
                }
                io_buf_used+=rec_size;
            }
            ++records_written;
        };
        uint64_t empty_polls = 0;
        constexpr uint64_t max_idle_spins = 1000;
        constexpr uint64_t max_spins = 4096;
        while(!shutdown_recv && !stop_requested()){
            const shmbus::PollStatus st = cons->try_poll(handler);

            if(st == shmbus::PollStatus::Message || st == shmbus::PollStatus::Overrun){
                empty_polls = 0;
                continue;
            }
            ++empty_polls;
            if(empty_polls == max_idle_spins && io_buf_used>0){
                flush_buf();
            }
            if(empty_polls >= max_spins){ 
                empty_polls = 0;
                flush_buf();
                if(!cons->is_producer_alive()){
                    break;
                }                
            }
        }
        flush_buf();
        if(::fdatasync(sfd.fd) < -){
            throw std::system_error(errno, std::generic_category(), "fdatasync() failed");
        }
        std::cout << "[archiver_proc] record_written=" << records_written <<
            " bytes_written=" << bytes_written << " overruns=" << cons->overrun_count() << "\n";
        return 0;
    }
    catch(const std::exception& ex){
        std::cout << "[archiver_proc] fatal: " << ex.what() << "\n";
        return 1;
    }
}
