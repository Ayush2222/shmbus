#undef NDEBUG

#include "shmbus/spmc_bus.hpp"

#include <atomic>
#include <cassert>
#include <chrono>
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

constexpr uint16_t DATA_MSG = 0x0077;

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

void test_overrun_with_reliable() {
    constexpr std::size_t CAP = 256;
    constexpr uint64_t N = 200000;
    constexpr int BE_N = 4;
    const std::string shm = "/shmbus_overrun_mixed";
    ShmGuard guard(shm);

    auto prod = shmbus::SpmcProducer::create(shm, CAP);

    std::atomic<int> ready{0};
    std::atomic<bool> start{false};
    std::atomic<bool> prod_done{false};
    std::atomic<uint64_t> be_msgs{0};
    std::atomic<uint64_t> be_overruns{0};

    std::thread rel([&]() {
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

    std::vector<std::thread> be_threads;
    for (int id = 0; id < BE_N; ++id) {
        be_threads.emplace_back([&, id]() {
            auto cons = shmbus::BestEffortSpmcConsumer::attach(shm, CAP);
            ready.fetch_add(1, std::memory_order_release);
            while (!start.load(std::memory_order_acquire)) std::this_thread::yield();

            bool has_prev = false;
            bool had_overrun = false;
            uint64_t prev = 0;
            uint64_t msgs = 0;
            uint64_t polls = 0;

            for (;;) {
                bool done = prod_done.load(std::memory_order_acquire);
                bool called = false;

                auto st = cons.try_poll([&](const shmbus::MessageHeader& hdr,
                                            std::span<const std::byte> payload) {
                    called = true;
                    check_frame(hdr, payload);
                    if (has_prev) {
                        if (had_overrun) assert(hdr.seq > prev);
                        else assert(hdr.seq == prev + 1);
                    }
                    prev = hdr.seq;
                    has_prev = true;
                    had_overrun = false;
                    ++msgs;
                });

                if (st == shmbus::PollStatus::Overrun) {
                    assert(!called);
                    had_overrun = true;
                } else if (st == shmbus::PollStatus::Message) {
                    assert(called);
                } else {
                    assert(!called);
                    if (done) break;
                }

                ++polls;
                if ((polls % static_cast<uint64_t>(8 + id * 7)) == 0) {
                    std::this_thread::sleep_for(std::chrono::microseconds(40 + id * 35));
                }
            }

            be_msgs.fetch_add(msgs, std::memory_order_relaxed);
            be_overruns.fetch_add(cons.overrun_count(), std::memory_order_relaxed);
        });
    }

    while (ready.load(std::memory_order_acquire) < 1 + BE_N) std::this_thread::yield();
    start.store(true, std::memory_order_release);

    std::vector<std::byte> buf;
    for (uint64_t seq = 0; seq < N; ++seq) {
        make_payload(buf, seq);
        while (!prod.try_push(DATA_MSG, buf)) std::this_thread::yield();
    }
    prod_done.store(true, std::memory_order_release);

    rel.join();
    for (auto& t : be_threads) t.join();

    assert(be_overruns.load() > 0);
    std::cout << "test_overrun_with_reliable ok (msgs=" << be_msgs.load()
              << ", overruns=" << be_overruns.load() << ")\n";
}

void test_overrun_blast() {
    constexpr std::size_t CAP = 256;
    constexpr uint64_t N = 300000;
    constexpr int BE_N = 4;
    const std::string shm = "/shmbus_overrun_blast";
    ShmGuard guard(shm);

    auto prod = shmbus::SpmcProducer::create(shm, CAP);

    std::atomic<int> ready{0};
    std::atomic<bool> start{false};
    std::atomic<bool> prod_done{false};
    std::atomic<uint64_t> be_msgs{0};
    std::atomic<uint64_t> be_overruns{0};

    std::vector<std::thread> be_threads;
    for (int id = 0; id < BE_N; ++id) {
        be_threads.emplace_back([&, id]() {
            auto cons = shmbus::BestEffortSpmcConsumer::attach(shm, CAP);
            ready.fetch_add(1, std::memory_order_release);
            while (!start.load(std::memory_order_acquire)) std::this_thread::yield();

            bool has_prev = false;
            bool had_overrun = false;
            uint64_t prev = 0;
            uint64_t msgs = 0;
            uint64_t polls = 0;

            for (;;) {
                bool done = prod_done.load(std::memory_order_acquire);
                auto st = cons.try_poll([&](const shmbus::MessageHeader& hdr,
                                            std::span<const std::byte> payload) {
                    check_frame(hdr, payload);
                    if (has_prev) {
                        if (had_overrun) assert(hdr.seq > prev);
                        else assert(hdr.seq == prev + 1);
                    }
                    prev = hdr.seq;
                    has_prev = true;
                    had_overrun = false;
                    ++msgs;
                });

                if (st == shmbus::PollStatus::Overrun) {
                    had_overrun = true;
                } else if (st == shmbus::PollStatus::Empty && done) {
                    break;
                }

                ++polls;
                if (id > 0 && (polls % static_cast<uint64_t>(16 * id)) == 0) {
                    std::this_thread::sleep_for(std::chrono::microseconds(25 * id));
                }
            }

            be_msgs.fetch_add(msgs, std::memory_order_relaxed);
            be_overruns.fetch_add(cons.overrun_count(), std::memory_order_relaxed);
        });
    }

    while (ready.load(std::memory_order_acquire) < BE_N) std::this_thread::yield();
    start.store(true, std::memory_order_release);

    std::vector<std::byte> buf;
    for (uint64_t seq = 0; seq < N; ++seq) {
        make_payload(buf, seq);
        assert(prod.try_push(DATA_MSG, buf));
    }
    prod_done.store(true, std::memory_order_release);

    for (auto& t : be_threads) t.join();

    assert(be_overruns.load() > 0);
    std::cout << "test_overrun_blast ok (msgs=" << be_msgs.load()
              << ", overruns=" << be_overruns.load() << ")\n";
}

int main() {
    test_overrun_with_reliable();
    test_overrun_blast();
    return 0;
}
