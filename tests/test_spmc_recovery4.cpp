#undef NDEBUG
#include "shmbus/spmc_bus.hpp"
#include "shmbus/spmc_reaper.hpp"

namespace{
void check(bool cond, const char* expr, int line){
    if(!cond){
        std::cout << "FAIL at line " << line << ": " << expr << "\n";
        std::abort();
    }
}
}

#define CHECK(expr) check((expr), #expr, __LINE__)
struct Msg{
    uint64_t a;
    uint64_t b;
};
int main(){
    using namespace shmbus;

    const std::string name = "reaper4";
    constexpr std::size_t cap = 64 * 1024;
    constexpr int kr = 2;
    constexpr int kc = 6;
    constexpr int iters = 400;
    constexpr int kw = 3;
    constexpr int kkill = 4;
    ::shm_unlink(name.c_str());

    auto prod = SpmcProducer::create(name, cap);
    int fd[2];
    CHECK(::pipe(fd) ==0);
    int flags = ::fcntl(
    

}
