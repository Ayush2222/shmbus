#include <shmbus/spsc_ring.hpp>
#include <thread>

struct TestEvent{
    uint64_t seq;
    uint64_t payload;
    uint64_t checksum;
    uint64_t padding[5];
};
static_assert(sizeof(TestEvent) == 64);

void producer(){
    shmbus::SPSC_Producer prod = shmbus::SPSC_Producer<TestEvent>::create("/test_tsan", (1<<10));
    for(uint64_t i=0;i<(1<<20);i++){
        TestEvent t{i, i*2, i^(i*2),{}};
        while(!prod.try_push(t)){}
    }
}
void consumer(){
    shmbus::SPSC_Consumer cons = shmbus::SPSC_Consumer<TestEvent>::open("/test_tsan", (1<<10));
    for(uint64_t i=0;i<(1<<20);i++){
        TestEvent t;
        while(!cons.try_pop(t)){}
        assert(t.seq==i);
        assert(t.payload == i*2);
        assert(t.checksum == (i^(i*2)));
    }
}
int main(){
    printf("Test for tsan");
    std::thread t1(producer);
    std::thread t2(consumer);

    t1.join();
    t2.join();
    return 0;
}
