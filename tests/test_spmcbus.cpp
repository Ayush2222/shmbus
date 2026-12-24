#include "shmbus/spmc_bus.hpp"

#include <iostream>
#include <string>
#include <cstring>

int main(){
    shmbus::SpmcProducer prod = shmbus::SpmcProducer::create("/spmc", 1024);
    shmbus::ReliableSpmcConsumer cons = shmbus::ReliableSpmcConsumer::attach("/spmc", 1024);
    shmbus::ReliableSpmcConsumer cons2 = shmbus::ReliableSpmcConsumer::attach("/spmc", 1024);     
    auto a = prod.try_reserve(0x0001, (1<<9)-16);
    std::cout << "SIZEOF(shmbus::MessageHeader) = "  << sizeof(shmbus::MessageHeader) << "\n";
    if(!a){std::cout << "failed_reserve\n";return 0;}
    std::cout << a->data() << "\n";
    std::cout << a->size() << "\n";
    std::string s = "check...";
    memcpy(a->data(), s.data(), s.size());
    prod.commit(); 
    
    cons.try_poll([](const shmbus::MessageHeader& hdr, auto sp){
                    std::string_view st{reinterpret_cast<const char*>(sp.data()), sp.size()};
                    std::cout << "found data: "<<  st << "\n";
            });
    cons2.try_poll([](const shmbus::MessageHeader& hdr, auto sp){
                    std::string_view st{reinterpret_cast<const char*>(sp.data()), sp.size()};
                    std::cout << "found data2ndreader: "<<  st << "\n";
            });
    std::cout << "Success\n";
    return 0;
}  
