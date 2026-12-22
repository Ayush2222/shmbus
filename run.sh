rm /dev/shm/*
cmake --preset release
cmake --preset tsan
cmake --preset asan

cmake --build build/release
cmake --build build/asan
cmake --build build/tsan

./build/release/${1}
./build/asan/${1}
setarch $(uname -m) -R ./build/tsan/${1}

setarch $(uname -m) -R ctest --test-dir build/tsan --output-on-failure
ctest --test-dir build/release --output-on-failure
ctest --test-dir build/asan --output-on-failure

