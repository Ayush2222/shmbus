#undef NDEBUG

#include "shmbus/spmc_bus.hpp"

#include <atomic>
#include <cassert>
#include <cerrno>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <iostream>
#include <new>
#include <span>
#include <string>
#include <sys/mman.h>
#include <sys/wait.h>
#include <thread>
#include <unistd.h>
#include <vector>

struct ShmGuard {
    std::string name;
    explicit ShmGuard(std::string n) : name(std::move(n)) { ::shm_unlink(name.c_str()); }
    ~ShmGuard() { ::shm_unlink(name.c_str()); }
};

struct CtrlBlock {
    std::atomic<uint32_t> done{0};
    std::atomic<uint64_t> be_overruns{0};
    std::atomic<uint64_t> be_msgs{0};
};

constexpr std::size_t CAP = 4096;
constexpr uint64_t N = 50000;
constexpr uint16_t DATA_MSG = 0x0099;

static uint32_t msg_len(uint64_t seq) {
    return static_cast<uint32_t>((seq % 64u) + 8u);
}

static std::byte msg_byte(uint64_t seq, std::size_t i) {
    return static_cast<std::byte>(((seq * 37u) ^ (i * 13u)) & 0xFFu);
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

static void send_ready(int fd) {
    char b = 1;
    ssize_t n;
    do {
        n = ::write(fd, &b, 1);
    } while (n == -1 && errno == EINTR);
    assert(n == 1);
}

static void wait_ready(int fd, std::size_t count) {
    char b;
    std::size_t got = 0;
    while (got < count) {
        ssize_t n = ::read(fd, &b, 1);
        if (n == -1 && errno == EINTR) continue;
        assert(n == 1);
        ++got;
    }
}

static void run_reliable(const std::string& shm, int pipe_w, bool slow) {
    {
        auto cons = shmbus::ReliableSpmcConsumer::attach(shm, CAP);
        send_ready(pipe_w);
        ::close(pipe_w);

        uint64_t exp = 0;
        while (exp < N) {
            bool ok = cons.try_poll([&](const shmbus::MessageHeader& hdr,
                                        std::span<const std::byte> payload) {
                assert(hdr.seq == exp);
                check_frame(hdr, payload);
                ++exp;
            });
            if (!ok) {
                std::this_thread::yield();
            } else if (slow && (exp % 64u == 0)) {
                std::this_thread::yield();
            }
        }
        assert(!cons.try_poll([](const shmbus::MessageHeader&, std::span<const std::byte>) {
            assert(false);
        }));
    }
    ::_exit(0);
}

static void run_besteffort(const std::string& shm, int pipe_w, CtrlBlock* ctrl, bool jitter) {
    {
        auto cons = shmbus::BestEffortSpmcConsumer::attach(shm, CAP);
        send_ready(pipe_w);
        ::close(pipe_w);

        bool has_prev = false;
        bool had_overrun = false;
        uint64_t prev = 0;
        uint64_t msgs = 0;
        uint64_t polls = 0;

        for (;;) {
            bool done = ctrl->done.load(std::memory_order_acquire) != 0;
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
                std::this_thread::yield();
            }

            ++polls;
            if (jitter && (polls % 32u == 0)) {
                std::this_thread::sleep_for(std::chrono::microseconds(150));
            }
        }

        ctrl->be_msgs.fetch_add(msgs, std::memory_order_relaxed);
        ctrl->be_overruns.fetch_add(cons.overrun_count(), std::memory_order_relaxed);
    }
    ::_exit(0);
}

int main() {
    static_assert(std::atomic<uint32_t>::is_always_lock_free);
    static_assert(std::atomic<uint64_t>::is_always_lock_free);

    const std::string shm = "/shmbus_ipc_test";
    ShmGuard guard(shm);

    void* mem = ::mmap(nullptr, sizeof(CtrlBlock), PROT_READ | PROT_WRITE,
                       MAP_SHARED | MAP_ANONYMOUS, -1, 0);
    assert(mem != MAP_FAILED);
    auto* ctrl = new (mem) CtrlBlock{};

    auto prod = shmbus::SpmcProducer::create(shm, CAP);

    int pfd[2];
    assert(::pipe(pfd) == 0);
    std::cout.flush();
    std::cerr.flush();

    std::vector<pid_t> pids;
    for (int i = 0; i < 4; ++i) {
        pid_t pid = ::fork();
        assert(pid >= 0);
        if (pid == 0) {
            ::close(pfd[0]);
            if (i == 0) run_reliable(shm, pfd[1], false);
            else if (i == 1) run_reliable(shm, pfd[1], true);
            else if (i == 2) run_besteffort(shm, pfd[1], ctrl, false);
            else run_besteffort(shm, pfd[1], ctrl, true);
        }
        pids.push_back(pid);
    }

    ::close(pfd[1]);
    wait_ready(pfd[0], pids.size());
    ::close(pfd[0]);

    std::vector<std::byte> buf;
    for (uint64_t seq = 0; seq < N; ++seq) {
        make_payload(buf, seq);
        while (!prod.try_push(DATA_MSG, buf)) std::this_thread::yield();
    }
    ctrl->done.store(1, std::memory_order_release);

    for (pid_t pid : pids) {
        int st = 0;
        pid_t w;
        do {
            w = ::waitpid(pid, &st, 0);
        } while (w == -1 && errno == EINTR);
        assert(w == pid);
        assert(WIFEXITED(st) && WEXITSTATUS(st) == 0);
    }

    uint64_t msgs = ctrl->be_msgs.load(std::memory_order_relaxed);
    uint64_t overruns = ctrl->be_overruns.load(std::memory_order_relaxed);
    ::munmap(mem, sizeof(CtrlBlock));

    std::cout << "test_spmc_ipc ok (be_msgs=" << msgs << ", be_overruns=" << overruns << ")\n";
    return 0;
}
