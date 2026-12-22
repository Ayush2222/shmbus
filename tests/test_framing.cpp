#include <shmbus/byte_ring.hpp>

#include <string>
#include <cassert>
#include <iostream>
#include <string_view>

auto as_bytes(std::string_view s) {
    return std::as_bytes(std::span{s.data(), s.size()});
}

std::string_view as_str(std::span<const std::byte> b) {
    return {reinterpret_cast<const char*>(b.data()), b.size()};
}

int main(){
    shmbus::ByteRingProducer prod = shmbus::ByteRingProducer::create("/shm_byte_ring", 1<<8);
    shmbus::ByteRingConsumer cons = shmbus::ByteRingConsumer::open("/shm_byte_ring", 1<<8);
    
    std::string str = "hello";
    bool pushed = prod.try_push(0x0001, std::as_bytes(std::span{str.c_str(), str.size()}));

    auto slot = prod.try_reserve(2,4);
    assert(slot.has_value());
    std::memcpy(slot->data(), "abcd", 4);
    prod.commit();

    assert(prod.try_push(3, {}));
        
    assert(cons.try_poll([](const shmbus::MessageHeader& h, auto data){
                    assert(h.seq == 0 && h.msg_type == 1 && as_str(data)=="hello");
                    } )) ;

    assert(cons.try_poll([](const shmbus::MessageHeader& h, auto data){
                    assert(h.seq == 1 && h.msg_type == 2 && as_str(data)=="abcd");
                    } )) ;
    assert(cons.try_poll([](const shmbus::MessageHeader& h, auto data){
                    assert(h.seq == 2 && h.msg_type == 3 && data.empty());
                    } )) ;
    assert(!cons.try_poll([](const shmbus::MessageHeader&, auto) {}));
    
    //next test
    {
    auto prod = shmbus::ByteRingProducer::create("/test_wrap", 128);
    auto cons= shmbus::ByteRingConsumer::open("/test_wrap", 128);
   
    std::string msg(32, 'A');
    assert(prod.try_push(1,as_bytes(msg)));
    assert(prod.try_push(1,as_bytes(msg)));
    assert(!prod.try_push(1,as_bytes(msg)));
    
    assert(cons.try_poll([](const shmbus::MessageHeader& h, auto) { assert(h.seq==0);}));
    assert(prod.try_push(2, as_bytes("wrapped_payload__")));//17bytes

    assert(cons.try_poll([](const shmbus::MessageHeader& h, auto){assert(h.seq==1);}));
    
    assert(cons.try_poll([](const shmbus::MessageHeader& h, auto data){
                    assert(h.seq==2&& h.msg_type==2 &&as_str(data) == "wrapped_payload__");
                    }));
    }
    return 0;
}
