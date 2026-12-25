#include "stream_gateway/can_log_reader.h"

#include <chrono>
#include <cmath>
#include <cctype>
#include <string>

namespace stream_gateway {
namespace {

std::string_view trim(std::string_view value) {
    while (!value.empty() &&
           std::isspace(static_cast<unsigned char>(value.front())) != 0) {
        value.remove_prefix(1);
    }

    while (!value.empty() &&
           std::isspace(static_cast<unsigned char>(value.back())) != 0) {
        value.remove_suffix(1);
    }

    return value;
}

int hex_value(char ch) {
    if (ch >= '0' && ch <= '9') {
        return ch - '0';
    }
    if (ch >= 'a' && ch <= 'f') {
        return ch - 'a' + 10;
    }
    if (ch >= 'A' && ch <= 'F') {
        return ch - 'A' + 10;
    }
    return -1;
}

bool parse_double(std::string_view text, double& output) {
    if (text.empty()) {
        return false;
    }

    try {
        const std::string value(text);
        std::size_t parsed_characters = 0;
        output = std::stod(value, &parsed_characters);
        return parsed_characters == value.size() && std::isfinite(output);
    } catch (...) {
        return false;
    }
}

bool parse_can_id(std::string_view text, std::uint32_t& id) {
    if (text.empty() || text.size() > 8) {
        return false;
    }

    std::uint32_t value = 0;
    for (const char ch : text) {
        const int digit = hex_value(ch);
        if (digit < 0) {
            return false;
        }
        value = value * 16U + static_cast<std::uint32_t>(digit);
    }

    if (value > 0x1FFFFFFFU) {
        return false;
    }

    id = value;
    return true;
}

bool parse_hex_byte(char high, char low, std::uint8_t& output) {
    const int high_value = hex_value(high);
    const int low_value = hex_value(low);
    if (high_value < 0 || low_value < 0) {
        return false;
    }

    output = static_cast<std::uint8_t>((high_value << 4) | low_value);
    return true;
}

std::chrono::steady_clock::time_point make_timestamp(double seconds) {
    const auto duration =
        std::chrono::duration_cast<std::chrono::steady_clock::duration>(
            std::chrono::duration<double>(seconds)
        );
    return std::chrono::steady_clock::time_point(duration);
}

}  // namespace

CanLogParseResult parse_can_log_line(std::string_view raw_line) {
    CanLogParseResult result;
    std::string_view line = trim(raw_line);

    if (line.empty() || line.front() == '#') {
        result.error = CanLogParseError::empty_line;
        return result;
    }

    bool has_timestamp = false;
    double timestamp_seconds = 0.0;

    if (line.front() == '(') {
        const std::size_t timestamp_end = line.find(')');
        if (timestamp_end == std::string_view::npos ||
            !parse_double(trim(line.substr(1, timestamp_end - 1)), timestamp_seconds) ||
            timestamp_seconds < 0.0) {
            result.error = CanLogParseError::invalid_timestamp;
            return result;
        }

        has_timestamp = true;
        line = trim(line.substr(timestamp_end + 1));
    }

    const std::size_t interface_end = line.find_first_of(" \t");
    if (interface_end == std::string_view::npos) {
        result.error = CanLogParseError::invalid_frame_token;
        return result;
    }

    const std::string_view interface_name = trim(line.substr(0, interface_end));
    line = trim(line.substr(interface_end + 1));

    if (interface_name.empty() || line.empty() ||
        line.find_first_of(" \t") != std::string_view::npos) {
        result.error = CanLogParseError::invalid_frame_token;
        return result;
    }

    const std::size_t delimiter = line.find('#');
    if (delimiter == std::string_view::npos) {
        result.error = CanLogParseError::invalid_frame_token;
        return result;
    }

    const std::string_view id_text = line.substr(0, delimiter);
    const std::string_view data_text = line.substr(delimiter + 1);

    std::uint32_t id = 0;
    if (!parse_can_id(id_text, id)) {
        result.error = CanLogParseError::invalid_id;
        return result;
    }

    if (data_text.size() % 2 != 0 || data_text.size() > 16 ||
        data_text.find('#') != std::string_view::npos) {
        result.error = CanLogParseError::invalid_data;
        return result;
    }

    CanFrame frame;
    frame.id = id;
    frame.dlc = static_cast<std::uint8_t>(data_text.size() / 2);

    for (std::size_t index = 0; index < frame.dlc; ++index) {
        if (!parse_hex_byte(
                data_text[index * 2],
                data_text[index * 2 + 1],
                frame.data[index])) {
            result.error = CanLogParseError::invalid_data;
            return result;
        }
    }

    frame.timestamp = has_timestamp
        ? make_timestamp(timestamp_seconds)
        : std::chrono::steady_clock::now();

    result.error = CanLogParseError::none;
    result.frame = frame;
    return result;
}

CanLogReader::CanLogReader(std::istream& input) : input_(&input) {}

bool CanLogReader::read_next(CanFrame& frame) {
    if (input_ == nullptr || !(*input_)) {
        return false;
    }

    std::string line;
    while (std::getline(*input_, line)) {
        ++line_number_;

        const CanLogParseResult parsed = parse_can_log_line(line);
        if (parsed.error == CanLogParseError::none) {
            frame = parsed.frame;
            return true;
        }

        ++skipped_line_count_;
    }

    return false;
}

std::size_t CanLogReader::line_number() const noexcept {
    return line_number_;
}

std::size_t CanLogReader::skipped_line_count() const noexcept {
    return skipped_line_count_;
}

}  // namespace stream_gateway
