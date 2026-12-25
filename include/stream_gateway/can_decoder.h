#pragma once

#include <cstdint>
#include <string>
#include <unordered_map>
#include <vector>

#include "stream_gateway/can_frame.h"
#include "stream_gateway/signal.h"

namespace stream_gateway {

// Describes how to extract one signal from a CAN frame: an unsigned
// little-endian integer of byte_count bytes starting at byte_offset,
// converted with value = raw * scale + offset. Values outside
// [min_value, max_value] decode with SignalQuality::invalid.
struct SignalSpec {
    std::uint32_t frame_id{0};
    std::uint8_t byte_offset{0};
    std::uint8_t byte_count{1};
    std::string name;
    double scale{1.0};
    double offset{0.0};
    double min_value{0.0};
    double max_value{0.0};
    bool is_alert{false};
};

// In-memory signal database. A real system would load a DBC file;
// this skeleton keeps an explicit table for clarity.
class SignalDatabase {
public:
    void add(SignalSpec spec);

    [[nodiscard]] const std::vector<SignalSpec>& specs_for(
        std::uint32_t frame_id) const;

private:
    std::unordered_map<std::uint32_t, std::vector<SignalSpec>> by_id_;
};

// Demo signal table matching the sample replay log format.
SignalDatabase make_default_signal_database();

// Decodes every signal spec matching frame.id. Specs whose bytes are not
// fully contained in frame.dlc are silently skipped (frame too short).
std::vector<SignalUpdate> decode_frame(const CanFrame& frame,
                                       const SignalDatabase& database);

}  // namespace stream_gateway
