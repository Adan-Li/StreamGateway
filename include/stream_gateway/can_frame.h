#pragma once

#include <array>
#include <chrono>
#include <cstdint>

namespace stream_gateway {

struct CanFrame {
    std::uint32_t id{};
    std::uint8_t dlc{};
    std::array<std::uint8_t, 8> data{};
    std::chrono::steady_clock::time_point timestamp{};
};

}  // namespace stream_gateway
