#pragma once
#include <cstdint> 
#include <ctime>
#include <type_traits>

namespace examples{
    enum MsgType : uint16_t{
        OrderAdd = 1,
        Trade = 2,
        Cancel = 3,
        Shutdown = 4,
    };
    struct alignas(8) OrderAddEvent{
        uint64_t send_ts_ns;
        uint64_t order_id;
        uint32_t symbol_id;
        uint32_t qty;
        int64_t price_ticks;
        uint8_t side;
        uint8_t pad[7]{};
    };

    struct alignas(8) TradeEvent{
        uint64_t send_ts_ns;
        uint64_t trade_id;
        uint32_t symbol_id;
        uint32_t qty;
        int64_t price_ticks;
    };

    struct alignas(8) CancelEvent{
        uint64_t send_ts_ns;
        uint64_t order_id;
        uint32_t symbol_id;
        uint32_t pad{};
    };

    static_assert(std::is_trivially_copyable_v<OrderAddEvent>);
    static_assert(std::is_trivially_copyable_v<TradeEvent>);
    static_assert(std::is_trivially_copyable_v<CancelEvent>);
    static_assert(sizeof(OrderAddEvent) == 40);
    static_assert(sizeof(TradeEvent)==32);
    static_assert(sizeof(CancelEvent)==24);

    inline uint64_t now_ns() noexcept{
        timespec ts{};
        ::clock_gettime(CLOCK_MONOTONIC_RAW, &ts);
        return static_cast<uint64_t>(ts.tv_sec) * 1000000000ULL +
            static_cast<uint64_t>(ts.tv_nsec);
    }

}
