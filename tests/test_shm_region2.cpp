#include <shmbus/shm_region.hpp>
#include <cassert>
#include <cstddef>
#include <cstring>
#include <iostream>
#include <string>
#include <sys/wait.h>
#include <unistd.h>

int main() {
    const std::string name = "/shmbus_test_2";
    const std::size_t size = 4096;
    const char* msg = "test shared memory";

    int pipefd[2];
    bool x = pipe(pipefd);
    assert(x == 0);//in release mode it failed as assert were deleted and the pipe was never created

    std::cout.flush();
    pid_t pid = fork();
    assert(pid >= 0);

    if (pid == 0) {
        close(pipefd[1]);

        char ready = 0;
        ssize_t n = read(pipefd[0], &ready, 1);
        close(pipefd[0]);
        assert(n == 1);

        {
            auto reader = shmbus::ShmRegion::open(name, size);
            assert(std::strcmp(static_cast<const char*>(reader.data()), msg) == 0);
            std::cout << "Read: " << static_cast<const char*>(reader.data()) << std::endl;
        }
        _exit(0);
    }

    close(pipefd[0]);

    {
        auto writer = shmbus::ShmRegion::create(name, size);
        std::memcpy(writer.data(), msg, std::strlen(msg) + 1);

        char ready = 1;
        ssize_t n = write(pipefd[1], &ready, 1);
        close(pipefd[1]);
        assert(n == 1);

        int status = 0;
        pid_t x = waitpid(pid, &status, 0);
        assert(x == pid);
        assert(WIFEXITED(status) && WEXITSTATUS(status) == 0);
    }
    std::cout << "PASS: test_shm_region\n";
    return 0;
}
