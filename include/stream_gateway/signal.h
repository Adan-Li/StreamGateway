#pragma once

#include <chrono>
#include <cstdint>
#include <string>
#include <string_view>

namespace stream_gateway {

// Data quality carried alongside every signal value.
//   good    - freshly decoded, within the valid range
//   stale   - no update received within the configured timeout
//   invalid - decoded value outside the valid range
enum class SignalQuality : std::uint8_t {
    good,
    stale,
    invalid,
};

inline std::string_view to_string(SignalQuality quality) {
    switch (quality) {
        case SignalQuality::good:
            return "good";
        case SignalQuality::stale:
            return "stale";
        case SignalQuality::invalid:
            return "invalid";
    }
    return "invalid";
}

struct SignalValue {
    double value{0.0};
    SignalQuality quality{SignalQuality::invalid};
    std::chrono::steady_clock::time_point updated_at{};
    // Monotonic per-signal counter; increments on every repository apply.
    std::uint64_t sequence{0};
};

// One decoded signal change, flowing from the decoder thread into the
// repository and towards the broker. Alert updates must never be
// coalesced or dropped by slow-consumer handling.
struct SignalUpdate {
    std::string signal_name;
    SignalValue value;
    bool is_alert{false};
};

}  // namespace stream_gateway
