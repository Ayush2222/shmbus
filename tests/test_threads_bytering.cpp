#include "shmbus/byte_ring.hpp"
#include <iostream>
#include <thread>
#include <cstdint>

int main(){
    constexpr uint64_t size = 1<<10;
    auto prod = shmbus::ByteRingProducer::create("/test_tsan_frame", size);
    auto cons = shmbus::ByteRingConsumer::open("/test_tsan_frame",size);
    constexpr uint64_t N =100000;
    std::thread writer([&]{
            for(uint64_t i = 0;i<N;++i){
                uint32_t len = static_cast<uint32_t>(i%65);
                while(true){
                    if(auto slot = prod.try_reserve(1, len)){
                        for(std::size_t j =0;j<len;++j){
                            (*slot)[j] = static_cast<std::byte>((i+j) & 0xFF);//each slot is 8bits
                        }
                        prod.commit();
                        break;
                    }
                }
            }
        }); 
    bool x,y;
    std::thread reader([&]{
            for(uint64_t i = 0;i<N;++i){
            uint32_t expected_len = static_cast<uint32_t>(i%65);
            while(!cons.try_poll([&](const shmbus::MessageHeader& h, auto data){
                        y =(h.seq == i && h.length == expected_len);
                        assert(y);
                        for(std::size_t j=0;j<expected_len;++j){
                            x = (data[j] == static_cast<std::byte>((i+j) & 0xFF));
                            assert(x);
                            }})){}
            }
            if(x) y=~y;
            if(y) x=~x;
            });
    writer.join();
    reader.join();
   
    return 0;
}
