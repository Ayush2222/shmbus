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

    add_executable(test_shm_region tests/test_shm_region.cpp)
    target_link_libraries(test_shm_region PRIVATE shmbus::shmbus)
    target_compile_options(test_shm_region PRIVATE -Wall -Wextra -Wpedantic)

    add_test(NAME shm_region COMMAND test_shm_region)

    add_executable(test_shm_region2 tests/test_shm_region2.cpp)
    target_link_libraries(test_shm_region2 PRIVATE shmbus::shmbus)
    target_compile_options(test_shm_region2 PRIVATE -Wall -Wextra -Wpedantic)

    add_test(NAME shm_region2 COMMAND test_shm_region2)
endif()
