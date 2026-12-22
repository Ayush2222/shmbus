#include <shmbus/byte_ring.hpp>

#include <string>

int main(){
    shmbus::ByteRingProducer prod = shmbus::ByteRingProducer::create("/shm_byte_ring", 1<<8);
    shmbus::ByteRingConsumer cons = shmbus::ByteRingConsumer::open("/shm_byte_ring", 1<<8);
    
    std::string str = "hello";
    bool pushed = prod.try_push(0x0001, std::as_bytes(std::span{str.c_str(), str.size()}));

    auto slot = prod.try_reserve(2,4);
    assert(slot.has_value());
    std::memcpy(slot->data(), "abcd", 4);
    prod.commit();
        
    return 0;
}
