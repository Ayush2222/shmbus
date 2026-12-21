#include <shmbus/spsc_ring.hpp>
#include <thread>
#include <iostream>

struct TestEvent{
    uint64_t seq;
    uint64_t payload;
    uint64_t checksum;
    uint64_t padding[5];
};
static_assert(sizeof(TestEvent) == 64);

/*
void producer(){
    //shmbus::SPSC_Producer prod = shmbus::SPSC_Producer<TestEvent>::create("/test_tsan", (1<<10));
    for(uint64_t i=0;i<(1<<20);i++){
        TestEvent t{i, i*2, i^(i*2),{}};
        while(!prod.try_push(t)){}
    }
}
void consumer(){
    //shmbus::SPSC_Consumer cons = shmbus::SPSC_Consumer<TestEvent>::open("/test_tsan", (1<<10));
    for(uint64_t i=0;i<(1<<20);i++){
        TestEvent t;
        while(!cons.try_pop(t)){}
        assert(t.seq==i);
        assert(t.payload == i*2);
        assert(t.checksum == (i^(i*2)));
    }
}
*/
int main(){
    printf("Test for tsan");
    constexpr std::size_t CAPACITY = 1024;
    const std::string name = "/test_tsan";
    auto prod = shmbus::SPSC_Producer<TestEvent>::create(name, CAPACITY);
    auto cons = shmbus::SPSC_Consumer<TestEvent>::open(name, CAPACITY);

    constexpr uint64_t COUNT = 1'000'000;
    std::thread t_prod([&]() {
        for (uint64_t i = 0; i < COUNT; ++i) {
            TestEvent ev{i, i * 2, i ^ (i * 2), {}};
            while (!prod.try_push(ev)) {}
        }
    });

    std::thread t_cons([&]() {
        for (uint64_t i = 0; i < COUNT; ++i) {
            TestEvent ev{};
            while (!cons.try_pop(ev)) {}
            assert(ev.seq == i);
            assert(ev.payload == i * 2);
            assert(ev.checksum == (i ^ (i * 2)));
        }
    });

    t_prod.join();
    t_cons.join();

    std::cout << "PASS: TSan 2-thread SPSC (" << COUNT << " messages)\n";
    return 0;
}
