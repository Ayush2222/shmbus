#include <shmbus/spmc_bus.hpp>

#include <cassert>
#include <cstddef>
#include <cstdint>
#include <iostream>
#include <latch>
#include <span>
#include <sys/mman.h>
#include <thread>
#include <vector>

using namespace shmbus;

void test_reliable_spmc_threads() {
    constexpr const char* NAME = "/test_spmc_reliable";
    constexpr std::size_t CAP = 1024;
    constexpr int NUM_CONSUMERS = 4;
    constexpr uint64_t N = 1e3;

    ::shm_unlink(NAME);
    auto prod = SpmcProducer::create(NAME, CAP);

    std::latch all_attached(NUM_CONSUMERS);
    std::vector<std::thread> consumers;
    consumers.reserve(NUM_CONSUMERS);

    for (int id = 0; id < NUM_CONSUMERS; ++id) {
        consumers.emplace_back([&] {
           
            auto cons = ReliableSpmcConsumer::attach(NAME, CAP);
            all_attached.count_down();

            for (uint64_t i = 0; i < N; ++i) {
                uint32_t expected_len = static_cast<uint32_t>(i % 65);
                while (!cons.try_poll([&](const MessageHeader& h,
                                          std::span<const std::byte> data) {
                    assert(h.seq == i);
                    assert(h.msg_type == 1);
                    assert(h.length == expected_len);
                    assert(data.size() == expected_len);
                    for (uint32_t j = 0; j < expected_len; ++j) {
                        assert(data[j] == static_cast<std::byte>((i + j) & 0xFF));
                    }
                })) {
                    std::this_thread::yield();
                }
            }
        });
    }
    all_attached.wait();

    for (uint64_t i = 0; i < N; ++i) {
        uint32_t len = static_cast<uint32_t>(i % 65);
        while (true) {
            if (auto slot = prod.try_reserve(1, len)) {
                for (uint32_t j = 0; j < len; ++j) {
                    (*slot)[j] = static_cast<std::byte>((i + j) & 0xFF);
                }
                prod.commit();
                break;
            }
            std::this_thread::yield();
        }
    }

    for (auto& t : consumers) {
        t.join();
    }

    std::cout << "PASS: test_reliable_spmc_threads\n";
}

int main() {
    test_reliable_spmc_threads();
}
