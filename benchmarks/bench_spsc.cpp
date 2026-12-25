#include <shmbus/spsc_ring.hpp>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <iomanip>
#include <iostream>
#include <new>
#include <string>
#include <sys/mman.h>
#include <sys/wait.h>
#include <thread>
#include <unistd.h>
#include <vector>

#ifdef __linux__
#include <sched.h>
#endif

struct alignas(64) BenchEvent {
    uint64_t seq;
    uint64_t payload;
    uint64_t padding[6];
};
static_assert(sizeof(BenchEvent) == 64);

class ProcessBarrier {
    static_assert(std::atomic<int>::is_always_lock_free);
    std::atomic<int>* count_;

public:
    ProcessBarrier() {
        void* mem = mmap(nullptr, sizeof(std::atomic<int>), PROT_READ | PROT_WRITE,
                         MAP_SHARED | MAP_ANONYMOUS, -1, 0);
        if (mem == MAP_FAILED) {
            perror("mmap");
            std::exit(1);
        }
        count_ = new (mem) std::atomic<int>(0);
    }
    ~ProcessBarrier() { munmap(count_, sizeof(std::atomic<int>)); }

    ProcessBarrier(const ProcessBarrier&) = delete;
    ProcessBarrier& operator=(const ProcessBarrier&) = delete;

    void arrive_and_wait() {
        count_->fetch_add(1, std::memory_order_acq_rel);
        while (count_->load(std::memory_order_acquire) < 2) {
            std::this_thread::yield();
        }
    }
};

void pin_to_core(int core_id) {
#ifdef __linux__
    cpu_set_t set;
    CPU_ZERO(&set);
    CPU_SET(core_id, &set);
    if (sched_setaffinity(0, sizeof(set), &set) == -1) {
        perror("sched_setaffinity");
    }
#endif
#ifdef __APPLE__
#include <pthread/qos.h>
#endif
}

void run_pingpong_latency(int core_a, int core_b) {
    constexpr std::size_t CAP = 1024;
    constexpr std::size_t WARMUP = 100'000;
    constexpr std::size_t ITERS = 1'000'000;

    const std::string q_a2b = "/shmbus_bench_a2b";
    const std::string q_b2a = "/shmbus_bench_b2a";

    ProcessBarrier ready;

    pid_t pid = fork();
    if (pid < 0) {
        perror("fork");
        std::exit(1);
    }
    if (pid == 0) {
        // Child (Pong): pinned to core_b
        pin_to_core(core_b);
        auto prod = shmbus::SPSC_Producer<BenchEvent>::create(q_b2a, CAP);
        ready.arrive_and_wait();
        auto cons = shmbus::SPSC_Consumer<BenchEvent>::open(q_a2b, CAP);

        BenchEvent ev{};
        for (std::size_t i = 0; i < WARMUP + ITERS; ++i) {
            while (!cons.try_pop(ev)) {}
            while (!prod.try_push(ev)) {}
        }
        _exit(0);
    }

    // Parent (Ping): pinned to core_a
    pin_to_core(core_a);
    auto prod = shmbus::SPSC_Producer<BenchEvent>::create(q_a2b, CAP);
    ready.arrive_and_wait();
    auto cons = shmbus::SPSC_Consumer<BenchEvent>::open(q_b2a, CAP);

    BenchEvent ev{0, 42, {}};
    // Warmup (stabilizes CPU frequency & caches)
    for (std::size_t i = 0; i < WARMUP; ++i) {
        ev.seq = i;
        while (!prod.try_push(ev)) {}
        while (!cons.try_pop(ev)) {}
    }

    std::vector<double> one_way_ns;
    one_way_ns.reserve(ITERS);

    for (std::size_t i = 0; i < ITERS; ++i) {
        ev.seq = i;
        auto t0 = std::chrono::steady_clock::now();
        while (!prod.try_push(ev)) {}
        while (!cons.try_pop(ev)) {}
        auto t1 = std::chrono::steady_clock::now();

        double rtt_ns = std::chrono::duration<double, std::nano>(t1 - t0).count();
        one_way_ns.push_back(rtt_ns * 0.5);
    }

    waitpid(pid, nullptr, 0);

    std::sort(one_way_ns.begin(), one_way_ns.end());
    auto pct = [&](double p) {
        return one_way_ns[static_cast<std::size_t>(p * (one_way_ns.size() - 1))];
    };

    std::cout << std::fixed << std::setprecision(1);
    std::cout << "=== SPSC Cross-Process Ping-Pong One-Way Latency (" << ITERS << " iters) ===\n"
              << "  p50  : " << pct(0.50)   << " ns\n"
              << "  p90  : " << pct(0.90)   << " ns\n"
              << "  p99  : " << pct(0.99)   << " ns\n"
              << "  p99.9: " << pct(0.999)  << " ns\n"
              << "  max  : " << one_way_ns.back() << " ns\n\n";
}

void run_throughput(int core_a, int core_b) {
    constexpr std::size_t CAP = 1 << 16; // 65,536 slots
    constexpr uint64_t COUNT = 10'000'000;
    const std::string q_name = "/shmbus_bench_tp";

    ProcessBarrier ready;

    pid_t pid = fork();
    if (pid < 0) {
        perror("fork");
        std::exit(1);
    }
    if (pid == 0) {
        pin_to_core(core_b);
        ready.arrive_and_wait();
        auto cons = shmbus::SPSC_Consumer<BenchEvent>::open(q_name, CAP);
        BenchEvent ev{};
        for (uint64_t i = 0; i < COUNT; ++i) {
            while (!cons.try_pop(ev)) {}
        }
        _exit(0);
    }

    pin_to_core(core_a);
    auto prod = shmbus::SPSC_Producer<BenchEvent>::create(q_name, CAP);
    ready.arrive_and_wait();
    BenchEvent ev{0, 123, {}};

    auto t0 = std::chrono::steady_clock::now();
    for (uint64_t i = 0; i < COUNT; ++i) {
        ev.seq = i;
        while (!prod.try_push(ev)) {}
    }
    waitpid(pid, nullptr, 0);
    auto t1 = std::chrono::steady_clock::now();

    double secs = std::chrono::duration<double>(t1 - t0).count();
    double m_msgs_per_sec = (static_cast<double>(COUNT) / secs) / 1e6;
    double gb_per_sec = (static_cast<double>(COUNT * sizeof(BenchEvent)) / secs) / 1e9;

    std::cout << std::fixed << std::setprecision(2);
    std::cout << "=== SPSC Cross-Process Throughput (" << COUNT << " x 64B msgs) ===\n"
              << "  Time      : " << secs << " s\n"
              << "  Throughput: " << m_msgs_per_sec << " M msgs/sec (" << gb_per_sec << " GB/s)\n";
}

int main() {
    shm_unlink("/shmbus_bench_a2b");
    shm_unlink("/shmbus_bench_b2a");
    shm_unlink("/shmbus_bench_tp");
    run_pingpong_latency(/*core_a=*/0, /*core_b=*/1);
    run_throughput(/*core_a=*/0, /*core_b=*/1);
    return 0;
}