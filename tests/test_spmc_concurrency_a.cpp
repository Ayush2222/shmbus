#undef NDEBUG

#include "shmbus/spmc_bus.hpp"

#include <algorithm>
#include <array>
#include <atomic>
#include <cassert>
#include <cstddef>
#include <cstdint>
#include <iostream>
#include <span>
#include <string>
#include <sys/mman.h>
#include <thread>
#include <vector>

struct ShmGuard {
    std::string name;
    explicit ShmGuard(std::string n) : name(std::move(n)) { ::shm_unlink(name.c_str()); }
    ~ShmGuard() { ::shm_unlink(name.c_str()); }
};

constexpr uint16_t DATA_MSG = 0x0042;

static uint32_t msg_len(uint64_t seq) {
    return static_cast<uint32_t>((seq % 48u) + 8u);
}

static std::byte msg_byte(uint64_t seq, std::size_t i) {
    return static_cast<std::byte>(((seq * 31u) ^ i) & 0xFFu);
}

static void make_payload(std::vector<std::byte>& buf, uint64_t seq) {
    uint32_t len = msg_len(seq);
    buf.resize(len);
    for (std::size_t i = 0; i < len; ++i) buf[i] = msg_byte(seq, i);
}

static void check_frame(const shmbus::MessageHeader& hdr, std::span<const std::byte> data) {
    assert(hdr.msg_type == DATA_MSG);
    assert(hdr.msg_type != shmbus::SHMBUS_PADDING_MSG);
    assert(hdr.length == msg_len(hdr.seq));
    assert(data.size() == hdr.length);
    for (std::size_t i = 0; i < data.size(); ++i) {
        assert(data[i] == msg_byte(hdr.seq, i));
    }
}

void test_reliable_fanout() {
    constexpr std::size_t CAP = 1024;
    constexpr uint64_t N = 5000;
    constexpr int CONSUMERS = 4;
    const std::string shm = "/shmbus_conc_fanout";
    ShmGuard guard(shm);

    auto prod = shmbus::SpmcProducer::create(shm, CAP);

    std::atomic<int> ready{0};
    std::atomic<bool> start{false};
    std::vector<std::thread> threads;

    for (int id = 0; id < CONSUMERS; ++id) {
        threads.emplace_back([&]() {
            auto cons = shmbus::ReliableSpmcConsumer::attach(shm, CAP);
            ready.fetch_add(1, std::memory_order_release);
            while (!start.load(std::memory_order_acquire)) std::this_thread::yield();

            uint64_t exp = 0;
            while (exp < N) {
                bool ok = cons.try_poll([&](const shmbus::MessageHeader& hdr,
                                            std::span<const std::byte> payload) {
                    assert(hdr.seq == exp);
                    check_frame(hdr, payload);
                    ++exp;
                });
                if (!ok) std::this_thread::yield();
            }
            assert(!cons.try_poll([](const shmbus::MessageHeader&, std::span<const std::byte>) {
                assert(false);
            }));
        });
    }

    while (ready.load(std::memory_order_acquire) < CONSUMERS) std::this_thread::yield();
    start.store(true, std::memory_order_release);

    std::vector<std::byte> buf;
    for (uint64_t seq = 0; seq < N; ++seq) {
        make_payload(buf, seq);
        while (!prod.try_push(DATA_MSG, buf)) std::this_thread::yield();
    }

    for (auto& t : threads) t.join();
    std::cout << "test_reliable_fanout ok\n";
}

void test_attach_detach_churn() {
    constexpr std::size_t CAP = 256;
    constexpr int WORKERS = 4;
    constexpr int CYCLES = 300;
    const std::string shm = "/shmbus_conc_churn";
    ShmGuard guard(shm);

    auto prod = shmbus::SpmcProducer::create(shm, CAP);
    std::atomic<int> done{0};
    std::vector<std::thread> workers;

    for (int id = 0; id < WORKERS; ++id) {
        workers.emplace_back([&]() {
            for (int c = 0; c < CYCLES; ++c) {
                auto cons = shmbus::ReliableSpmcConsumer::attach(shm, CAP);
                bool has_prev = false;
                uint64_t prev = 0;
                int cnt = 0;

                while (cnt < 4) {
                    bool ok = cons.try_poll([&](const shmbus::MessageHeader& hdr,
                                                std::span<const std::byte> payload) {
                        check_frame(hdr, payload);
                        if (has_prev) assert(hdr.seq == prev + 1);
                        prev = hdr.seq;
                        has_prev = true;
                        ++cnt;
                    });
                    if (!ok) std::this_thread::yield();
                }
            }
            done.fetch_add(1, std::memory_order_release);
        });
    }

    std::vector<std::byte> buf;
    uint64_t seq = 0;
    while (done.load(std::memory_order_acquire) < WORKERS) {
        make_payload(buf, seq);
        if (prod.try_push(DATA_MSG, buf)) {
            ++seq;
        } else {
            std::this_thread::yield();
        }
    }

    for (auto& t : workers) t.join();
    std::cout << "test_attach_detach_churn ok (" << seq << " pushed)\n";
}

void test_move_assign_live() {
    constexpr std::size_t CAP = 256;
    constexpr int WORKERS = 2;
    constexpr int ROUNDS = 150;
    const std::string shm = "/shmbus_conc_move";
    ShmGuard guard(shm);

    auto prod = shmbus::SpmcProducer::create(shm, CAP);
    std::atomic<int> done{0};
    std::vector<std::thread> workers;

    for (int id = 0; id < WORKERS; ++id) {
        workers.emplace_back([&]() {
            auto cons = shmbus::ReliableSpmcConsumer::attach(shm, CAP);
            for (int r = 0; r < ROUNDS; ++r) {
                bool has_prev = false;
                uint64_t prev = 0;
                int cnt = 0;
                while (cnt < 6) {
                    bool ok = cons.try_poll([&](const shmbus::MessageHeader& hdr,
                                                std::span<const std::byte> payload) {
                        check_frame(hdr, payload);
                        if (has_prev) assert(hdr.seq == prev + 1);
                        prev = hdr.seq;
                        has_prev = true;
                        ++cnt;
                    });
                    if (!ok) std::this_thread::yield();
                }
                auto next = shmbus::ReliableSpmcConsumer::attach(shm, CAP);
                cons = std::move(next);
            }
            done.fetch_add(1, std::memory_order_release);
        });
    }

    std::vector<std::byte> buf;
    uint64_t seq = 0;
    while (done.load(std::memory_order_acquire) < WORKERS) {
        make_payload(buf, seq);
        if (prod.try_push(DATA_MSG, buf)) {
            ++seq;
        } else {
            std::this_thread::yield();
        }
    }

    for (auto& t : workers) t.join();
    std::cout << "test_move_assign_live ok (" << seq << " pushed)\n";
}

void test_mixed_no_overrun() {
    constexpr std::size_t CAP = 4096;
    constexpr uint64_t N = 1500;
    constexpr int REL_N = 2;
    constexpr int BE_N = 2;
    constexpr uint64_t MAX_IN_FLIGHT = 24;

    const std::string shm = "/shmbus_conc_mixed";
    ShmGuard guard(shm);

    auto prod = shmbus::SpmcProducer::create(shm, CAP);

    std::atomic<int> ready{0};
    std::atomic<bool> start{false};
    std::array<std::atomic<uint64_t>, BE_N> be_pos{};
    for (auto& p : be_pos) p.store(0, std::memory_order_relaxed);

    std::vector<std::thread> threads;

    for (int id = 0; id < REL_N; ++id) {
        threads.emplace_back([&]() {
            auto cons = shmbus::ReliableSpmcConsumer::attach(shm, CAP);
            ready.fetch_add(1, std::memory_order_release);
            while (!start.load(std::memory_order_acquire)) std::this_thread::yield();

            uint64_t exp = 0;
            while (exp < N) {
                bool ok = cons.try_poll([&](const shmbus::MessageHeader& hdr,
                                            std::span<const std::byte> payload) {
                    assert(hdr.seq == exp);
                    check_frame(hdr, payload);
                    ++exp;
                });
                if (!ok) std::this_thread::yield();
            }
        });
    }

    for (int id = 0; id < BE_N; ++id) {
        threads.emplace_back([&, id]() {
            auto cons = shmbus::BestEffortSpmcConsumer::attach(shm, CAP);
            ready.fetch_add(1, std::memory_order_release);
            while (!start.load(std::memory_order_acquire)) std::this_thread::yield();

            uint64_t exp = 0;
            while (exp < N) {
                auto st = cons.try_poll([&](const shmbus::MessageHeader& hdr,
                                            std::span<const std::byte> payload) {
                    assert(hdr.seq == exp);
                    check_frame(hdr, payload);
                    ++exp;
                });
                assert(st != shmbus::PollStatus::Overrun);
                if (st == shmbus::PollStatus::Message) {
                    be_pos[static_cast<std::size_t>(id)].store(exp, std::memory_order_release);
                } else {
                    std::this_thread::yield();
                }
            }
            assert(cons.overrun_count() == 0);
        });
    }

    while (ready.load(std::memory_order_acquire) < REL_N + BE_N) std::this_thread::yield();
    start.store(true, std::memory_order_release);

    std::vector<std::byte> buf;
    for (uint64_t seq = 0; seq < N; ++seq) {
        // pace producer so best-effort stays in ring even under tsan
        while (seq - std::min(be_pos[0].load(std::memory_order_acquire),
                              be_pos[1].load(std::memory_order_acquire)) >= MAX_IN_FLIGHT) {
            std::this_thread::yield();
        }
        make_payload(buf, seq);
        while (!prod.try_push(DATA_MSG, buf)) std::this_thread::yield();
    }

    for (auto& t : threads) t.join();
    std::cout << "test_mixed_no_overrun ok\n";
}

int main() {
    test_reliable_fanout();
    test_attach_detach_churn();
    test_move_assign_live();
    test_mixed_no_overrun();
    return 0;
}
