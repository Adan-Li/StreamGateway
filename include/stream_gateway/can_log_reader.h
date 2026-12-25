#pragma once

#include <cstddef>
#include <istream>
#include <string_view>

#include "stream_gateway/can_frame.h"

namespace stream_gateway {

enum class CanLogParseError {
    none,
    empty_line,
    invalid_timestamp,
    invalid_frame_token,
    invalid_id,
    invalid_data,
};

struct CanLogParseResult {
    CanLogParseError error{CanLogParseError::invalid_frame_token};
    CanFrame frame{};
};

// Supported input examples:
//   (1698661234.250000) vcan0 123#DEADBEEF
//   vcan0 123#DEADBEEF
CanLogParseResult parse_can_log_line(std::string_view line);

// Reads valid CAN log frames from an input stream and skips malformed lines.
class CanLogReader {
public:
    explicit CanLogReader(std::istream& input);

    bool read_next(CanFrame& frame);

    [[nodiscard]] std::size_t line_number() const noexcept;
    [[nodiscard]] std::size_t skipped_line_count() const noexcept;

private:
    std::istream* input_;
    std::size_t line_number_{0};
    std::size_t skipped_line_count_{0};
};

}  // namespace stream_gateway
