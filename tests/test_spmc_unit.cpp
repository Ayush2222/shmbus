#include "shmbus/spmc_bus.hpp"
#include <span>
#include <iostream>
int main(){
    constexpr int cap = 1024;
    shmbus::SpmcProducer prod = shmbus::SpmcProducer::create("/unit_spmc",1024);
    shmbus::ReliableSpmcConsumer cons1 = shmbus::ReliableSpmcConsumer::attach("/unit_spmc", 1024);
    shmbus::ReliableSpmcConsumer cons2  = shmbus::ReliableSpmcConsumer::attach("/unit_spmc", 1024);
    shmbus::BestEffortSpmcConsumer cons3 = shmbus::BestEffortSpmcConsumer::attach("/unit_spmc", 1024);

    prod.try_push(0x1, std::span<std::byte>());
    prod.try_push(0x1, std::as_bytes(std::span{"h"}));
    prod.try_push(0x1, std::as_bytes(std::span{"hi"}));
    prod.try_push(0x1, std::as_bytes(std::span{"hi____"}));
    prod.try_push(0x1, std::as_bytes(std::span{"hi____hi2___"}));
    prod.try_push(0x1, std::as_bytes(std::span{"hi____hi2______"}));
    prod.try_push(0x1, std::as_bytes(std::span{"hi____hi2______zi____zi2______"}));
    std::byte a[(cap>>1)-shmbus::FRAME_ALIGNMENT];
    prod.try_push(0x1, std::span<std::byte>(a));

    for(int i =0;i<7;i++){
        auto x = cons1.try_poll([](shmbus::MessageHeader hdr, auto x){
            std::cout << std::string(reinterpret_cast<const char*>(x.data()), x.size()) << "\n";
        });
    }
    for(int i =0;i<7;i++){
        auto x = cons2.try_poll([](shmbus::MessageHeader hdr, auto x){
            std::cout << std::string(reinterpret_cast<const char*>(x.data()), x.size()) << "\n";
        });
    }
    for(int i =0;i<7;i++){
        auto x = cons3.try_poll([](shmbus::MessageHeader hdr, auto x){
            std::cout << std::string(reinterpret_cast<const char*>(x.data()), x.size()) << "\n";
        });
    }
    return 0;
}