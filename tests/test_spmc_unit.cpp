#include "shmbus/spmc_bus.hpp"
#include <vector>
#include <span>
#include <iostream>
void test1(){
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
    for(int i=0;i<(int)((cap>>1)-shmbus::FRAME_ALIGNMENT);i++){
        a[i] = static_cast<std::byte>('a'+i%26);
    }
    prod.try_push(0x1, std::span<std::byte>(a));

    for(int i =0;i<8;i++){
        cons1.try_poll([](shmbus::MessageHeader, auto x){

            std::cout << std::string(reinterpret_cast<const char*>(x.data()), x.size()) << "\n";
        });
    }
    for(int i =0;i<8;i++){
        cons2.try_poll([](shmbus::MessageHeader, auto x){
            std::cout << std::string(reinterpret_cast<const char*>(x.data()), x.size()) << "\n";
        });
    }
    for(int i =0;i<8;i++){
        cons3.try_poll([](shmbus::MessageHeader, auto x){
            std::cout << std::string(reinterpret_cast<const char*>(x.data()), x.size()) << "\n";
        });
    }

    ::shm_unlink("/unit_spmc");
}

void test2(){
    shmbus::SpmcProducer prod = shmbus::SpmcProducer::create("/unit_spmc2", 256);
    shmbus::ReliableSpmcConsumer cons1 = shmbus::ReliableSpmcConsumer::attach("/unit_spmc2", 256);
    shmbus::BestEffortSpmcConsumer cons2 = shmbus::BestEffortSpmcConsumer::attach("/unit_spmc2", 256);
    for(int i =0;i<8;i++){prod.try_push(0x1, std::as_bytes(std::span{"123451234512345"}));}
    for(int i =0;i<16;i++){
        cons1.try_poll([](shmbus::MessageHeader, auto x){
                std::cout << std::string(reinterpret_cast<const char*>(x.data()), x.size()) << "LINE_END\n";
                });
    }
    for(int i =0;i<16;i++){
        cons2.try_poll([](shmbus::MessageHeader, auto x){

                std::cout << std::string(reinterpret_cast<const char*>(x.data()), x.size()) << "Line_end\n";
                });
    }
    std::cout << "NEXT\n\n";
    for(int i =0;i<7;i++){prod.try_push(0x1, std::as_bytes(std::span{"123451234512345"}));}
    prod.try_push(0x1, std::span<std::byte>());
    prod.try_push(0x1,std::span<std::byte>());
    prod.try_push(0x1,std::span<std::byte>());
    for(int i =0;i<16;i++){
        cons1.try_poll([](shmbus::MessageHeader, auto x){
                std::cout << std::string(reinterpret_cast<const char*>(x.data()), x.size()) << "LINE_END\n";
                });
    }
    for(int i =0;i<16;i++){
        cons2.try_poll([](shmbus::MessageHeader, auto x){

                std::cout << std::string(reinterpret_cast<const char*>(x.data()), x.size()) << "Line_end\n";
                });
    }
    ::shm_unlink("/unit_spmc2");
}

void test3(){
    std::cout << "3:\n";
    shmbus::SpmcProducer prod = shmbus::SpmcProducer::create("/unit_spmc3",256);
    shmbus::ReliableSpmcConsumer cons1 = shmbus::ReliableSpmcConsumer::attach("/unit_spmc3",256);
    shmbus::ReliableSpmcConsumer cons2  = shmbus::ReliableSpmcConsumer::attach("/unit_spmc3", 256);
    shmbus::BestEffortSpmcConsumer cons3 = shmbus::BestEffortSpmcConsumer::attach("/unit_spmc3", 256);

    while(prod.try_push(0x1, std::as_bytes(std::span{"123451234512345"})));
    while(cons1.try_poll([](shmbus::MessageHeader, auto x){

                std::cout << " 1 " <<std::string(reinterpret_cast<const char*>(x.data()), x.size()) << "Line_end\n";
                }));
        while(cons3.try_poll([](shmbus::MessageHeader, auto x){

                std::cout << " 3 " <<std::string(reinterpret_cast<const char*>(x.data()), x.size()) << "Line_end\n";
                })==shmbus::PollStatus::Message);
        std::cout << ((prod.try_push(0x1, std::as_bytes(std::span{"123451234512345"}))==1)?"T\n":"F\n");   
    while(cons2.try_poll([](shmbus::MessageHeader, auto x){

                std::cout << " 2 " <<std::string(reinterpret_cast<const char*>(x.data()), x.size()) << "Line_end\n";
                }));

    std::cout << ((prod.try_push(0x1, std::as_bytes(std::span{"123451234512345"}))==1)?"T\n":"F\n");
    ::shm_unlink("/unit_spmc3");
}
void test4(){
    
std::cout << "4:\n";
    shmbus::SpmcProducer prod = shmbus::SpmcProducer::create("/unit_spmc4",256);
shmbus::BestEffortSpmcConsumer cons3 = shmbus::BestEffortSpmcConsumer::attach("/unit_spmc4", 256);
    for(int i =0;i<16;i++){std::cout<<((prod.try_push(0x1, std::as_bytes(std::span{"123451234512345"}))) ? "T\n" : "F\n" );}
    
    std::cout << ((cons3.try_poll(
                    
                    [](shmbus::MessageHeader, auto x){

                std::cout << " ERR " <<std::string(reinterpret_cast<const char*>(x.data()), x.size()) << "Line_end\n";
                }

                    ))==shmbus::PollStatus::Overrun ? "T2\n" : "F2\n" );

    for(int i =0;i<5;i++){std::cout<<((prod.try_push(0x1, std::as_bytes(std::span{"123461234612346"}))) ? "T\n" : "F\n" );}
    
    std::cout << ((cons3.try_poll(
                    
                    [](shmbus::MessageHeader, auto x){

                std::cout << " 2 " <<std::string(reinterpret_cast<const char*>(x.data()), x.size()) << "Line_end\n";
                }

                    ))==shmbus::PollStatus::Overrun ? "T3\n" : "F3\n" );
    ::shm_unlink("/unit_spmc4");

}

void test5(){
    std::cout << "5:\n";
    shmbus::SpmcProducer prod = shmbus::SpmcProducer::create("/unit_spmc5",256);
   for(int i =0;i<50;i++){prod.try_push(0x1, std::as_bytes(std::span{"xx51234512345"}));}
    shmbus::ReliableSpmcConsumer cons2  = shmbus::ReliableSpmcConsumer::attach("/unit_spmc5", 256);
    shmbus::BestEffortSpmcConsumer cons3 = shmbus::BestEffortSpmcConsumer::attach("/unit_spmc5", 256);
    std::cout << ((cons3.try_poll(

                    [](shmbus::MessageHeader, auto x){

                std::cout << " xx " <<std::string(reinterpret_cast<const char*>(x.data()), x.size()) << "Line_end\n";
                }
                        ))==shmbus::PollStatus::Overrun ? "T3\n" : "F3\n" );

    std::cout << ((cons2.try_poll(

                    [](shmbus::MessageHeader, auto x){

                std::cout << " xx " <<std::string(reinterpret_cast<const char*>(x.data()), x.size()) << "Line_end\n";
                }
                        )) ? "T3\n" : "F3\n" );

    for(int i =0;i<10;i++){prod.try_push(0x1, std::as_bytes(std::span{"xx51"}));}

    for(int i =0;i<10;i++){
        std::cout << ((cons3.try_poll(

                    [](shmbus::MessageHeader, auto x){

                std::cout << " xx " <<std::string(reinterpret_cast<const char*>(x.data()), x.size()) << "Line_end  ";    
                }
                        ))==shmbus::PollStatus::Overrun ? "T31\n" : "F31\n" );

    std::cout << ((cons2.try_poll(

                    [](shmbus::MessageHeader, auto x){

                std::cout << " xx " <<std::string(reinterpret_cast<const char*>(x.data()), x.size()) << "Line_end  ";
                }
                        )) ? "T32\n" : "F32\n" );
    }
    ::shm_unlink("/unit_spmc5");

}

void test6(){
    shmbus::SpmcProducer prod = shmbus::SpmcProducer::create("/unit6", 256);
    std::vector<shmbus::ReliableSpmcConsumer> v;
    for(int i =0;i<16;i++){
        v.push_back(shmbus::ReliableSpmcConsumer::attach("/unit6", 256));
    }
    try{
                v.push_back(shmbus::ReliableSpmcConsumer::attach("/unit6", 256));
    }catch(const std::exception& e){
        std::cout << "ERROR CAUGHT: TESTPASSES " << e.what() << "\n";
    }

    shmbus::BestEffortSpmcConsumer cons3 = shmbus::BestEffortSpmcConsumer::attach("/unit6", 256);
    
    for(int i =0;i<6;i++){prod.try_push(0x1, std::as_bytes(std::span{"777"}));}
    
    for(int i =0;i<10;i++){
        std::cout << ((cons3.try_poll(

                    [](shmbus::MessageHeader, auto x){

                std::cout << " 777 " <<std::string(reinterpret_cast<const char*>(x.data()), x.size()) << "Line_end  ";
                }
                        ))==shmbus::PollStatus::Overrun ? "T31\n" : "F31\n" );

    }    
    
    shmbus::ReliableSpmcConsumer cons4(std::move(v[3]));
    
    std::cout << "movedres\n\n";
     for(int i =0;i<10;i++){
    std::cout << ((cons4.try_poll(

                    [](shmbus::MessageHeader, auto x){

                std::cout << " xx " <<std::string(reinterpret_cast<const char*>(x.data()), x.size()) << "Line_end  ";
                }
                        )) ? "T32\n" : "F32\n" );

     }
/*
     try{
     for(int i =0;i<10;i++){
    std::cout << ((v[3].try_poll(

                    [](shmbus::MessageHeader, auto x){

                std::cout << " xx " <<std::string(reinterpret_cast<const char*>(x.data()), x.size()) << "Line_end  ";
                }
                        )) ? "T32\n" : "F32\n" );

     }
     }catch(const std::exception& e){
         std::cout << e.what() << "\n";
     }
  *///segfault  
    try{
                v.push_back(shmbus::ReliableSpmcConsumer::attach("/unit6", 256));
    }catch(const std::exception& e){
        std::cout << "ERROR CAUGHT: TESTPASSES " << e.what() << "\n";
    }
    std::cout << "TEST6DONE\n";
    ::shm_unlink("/unit6");    
}
void test7(){
    try{
        shmbus::SpmcProducer::create("/unit7", 0);
    }catch(const std::exception& e){
        std::cout << e.what() << "\n";
    }

    try{
        shmbus::SpmcProducer::create("/unit7", 343);
    }catch(const std::exception& e){
        std::cout << e.what() << "\n";
    }
    try{
        shmbus::SpmcProducer::create("/unit7", 16);
    }catch(const std::exception& e){
        std::cout << e.what() << "\n";
    }
    shmbus::SpmcProducer prod = shmbus::SpmcProducer::create("/unit7", 32);
    try{
        shmbus::ReliableSpmcConsumer::attach("/unit7", 128);
    }catch(const std::exception& e){
        std::cout << e.what() << "\n";
    } 
    try{
        shmbus::BestEffortSpmcConsumer::attach("/unit7", 64);
    }catch(const std::exception& e){
        std::cout << e.what() << "\n";
    }
    try{
        prod.try_push(0xFFFF, std::span<std::byte>());

    }catch(const std::exception& e){
        std::cout << e.what() << "\n";
    }
    ::shm_unlink("/unit7");
}

int main(){
    test1();
    test2();
    test3();
    test4();
    test5();
    test6();
    test7();
    return 0;
}
