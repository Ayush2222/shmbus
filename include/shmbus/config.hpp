#pragma once
#include <cstdint>
inline constexpr uint64_t CACHE_LINE_SIZE = 64;
inline constexpr uint64_t MAX_CONSUMERS = 16;
inline constexpr uint64_t SHM_MAGIC = 0x32D31A7863743939ULL;
inline constexpr uint64_t SHM_VERSION = 1;
