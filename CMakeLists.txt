cmake_minimum_required(VERSION 3.20)
project(shmbus VERSION 0.1.0 LANGUAGES CXX)

add_library(shmbus INTERFACE)
add_library(shmbus::shmbus ALIAS shmbus)

target_compile_features(shmbus INTERFACE cxx_std_20)
target_include_directories(shmbus INTERFACE $<BUILD_INTERFACE: ${CMAKE_CURRENT_SOURCE_DIR}/include> $<INSTALL_INTERFACE:include>
        )

if(UNIX AND NOT APPLE)
    target_link_libraries(shmbus INTERFACE rt)
endif()

option(SHMBUS_BUILD_TESTS "Build unit and integration tests" ON)

if(SHMBUS_BUILD_TESTS)
    enable_testing()
    find_package(Threads REQUIRED)

    function(add_shmbus_test target_name source_file)
        add_executable(${target_name} ${source_file})
        target_link_libraries(${target_name} PRIVATE shmbus::shmbus Threads::Threads)
        target_compile_options(${target_name} PRIVATE -Wall -Wextra -Wpedantic)
        add_test(NAME ${target_name} COMMAND ${target_name})
    endfunction()

    add_shmbus_test(test_shm_region tests/test_shm_region.cpp)
    add_shmbus_test(test_shm_region2 tests/test_shm_region2.cpp)
    add_shmbus_test(test_spsc       tests/test_spsc.cpp)
    add_shmbus_test(test_framing    tests/test_framing.cpp)
    add_shmbus_test(test_tsan_framing tests/test_threads_bytering.cpp)
    add_shmbus_test(test_stub       tests/test_stub.cpp)
    add_shmbus_test(test_spmc       tests/test_spmcbus.cpp)
    add_shmbus_test(test_spmc2      tests/test_spmc_2.cpp)
    add_shmbus_test(test_spmc_unit      tests/test_spmc_unit.cpp)
    add_shmbus_test(test_spmc_2a      tests/test_spmc_concurrency_b.cpp)
    add_shmbus_test(test_spmc_2b      tests/test_spmc_concurrency_a.cpp)
    add_shmbus_test(test_spmc_3      tests/test_spmc_ipc.cpp)
    add_shmbus_test(test_spmc_recovery       tests/test_spmc_recovery.cpp)
    add_shmbus_test(test_spmc_recovery2    tests/test_spmc_recovery2.cpp)
    add_shmbus_test(test_spmc_recovery3 tests/test_spmc_recovery3.cpp)
    add_shmbus_test(test_spmc_recovery4 tests/test_spmc_recovery4.cpp)
    add_shmbus_test(test_spmc_recovery5 tests/test_spmc_recovery5.cpp)
    add_shmbus_test(test_spmc_recovery6 tests/test_spmc_recovery6.cpp)
endif()

option(SHMBUS_BUILD_BENCHMARKS "Build latency and throughput benchmarks" ON)

if(SHMBUS_BUILD_BENCHMARKS)
    find_package(Threads REQUIRED)

    add_executable(bench_spsc benchmarks/bench_spsc.cpp)
    target_link_libraries(bench_spsc PRIVATE shmbus::shmbus Threads::Threads)
    target_compile_options(bench_spsc PRIVATE -Wall -Wextra -Wpedantic)
endif()
