#include <shmbus/shm_region.hpp>
#include <cassert>
#include <cstring>
#include <iostream>

int main(){
    shm_unlink("/shmbus_test_1");
    const std::string name = "/shmbus_test_1";
    const std::size_t size = 4096;
    {
        auto writer = shmbus::ShmRegion::create(name, size);
        auto reader = shmbus::ShmRegion::open(name, size);

        const char* msg = "test shared memorry";
        std::memcpy(writer.data(), msg, std::strlen(msg) +1);

        assert(std::strcmp(static_cast<const char*>(reader.data()), msg) == 0);
        std::cout << "Read: " << static_cast<const char*>(reader.data()) << "\n";
    }
    std::cout << "PASS: test_shm_region\n";
    return 0;
}
