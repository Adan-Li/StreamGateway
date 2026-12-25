#include <chrono>
#include <cstdint>
#include <sstream>

#include <gtest/gtest.h>

#include "stream_gateway/can_log_reader.h"

namespace {

using stream_gateway::CanFrame;
using stream_gateway::CanLogParseError;
using stream_gateway::CanLogReader;
using stream_gateway::parse_can_log_line;

TEST(CanLogParserTest, ParsesCandumpLineWithTimestamp) {
    const auto result =
        parse_can_log_line("(1698661234.250000) vcan0 123#DEADBEEF");

    ASSERT_EQ(result.error, CanLogParseError::none);
    EXPECT_EQ(result.frame.id, 0x123u);
    EXPECT_EQ(result.frame.dlc, 4u);
    EXPECT_EQ(result.frame.data[0], static_cast<std::uint8_t>(0xDE));
    EXPECT_EQ(result.frame.data[1], static_cast<std::uint8_t>(0xAD));
    EXPECT_EQ(result.frame.data[2], static_cast<std::uint8_t>(0xBE));
    EXPECT_EQ(result.frame.data[3], static_cast<std::uint8_t>(0xEF));

    const double seconds =
        std::chrono::duration<double>(
            result.frame.timestamp.time_since_epoch()
        ).count();
    EXPECT_NEAR(seconds, 1698661234.25, 0.000001);
}

TEST(CanLogParserTest, ParsesLineWithoutTimestamp) {
    const auto result = parse_can_log_line("vcan0 123#010203");

    ASSERT_EQ(result.error, CanLogParseError::none);
    EXPECT_EQ(result.frame.id, 0x123u);
    EXPECT_EQ(result.frame.dlc, 3u);
    EXPECT_EQ(result.frame.data[0], 0x01u);
    EXPECT_EQ(result.frame.data[1], 0x02u);
    EXPECT_EQ(result.frame.data[2], 0x03u);
    EXPECT_GT(result.frame.timestamp, CanFrame{}.timestamp);
}

TEST(CanLogParserTest, AcceptsEmptyPayloadAsDlcZero) {
    const auto result = parse_can_log_line("vcan0 123#");

    ASSERT_EQ(result.error, CanLogParseError::none);
    EXPECT_EQ(result.frame.id, 0x123u);
    EXPECT_EQ(result.frame.dlc, 0u);
}

TEST(CanLogParserTest, RejectsInvalidTimestamp) {
    const auto result = parse_can_log_line("(not-a-time) vcan0 123#00");

    EXPECT_EQ(result.error, CanLogParseError::invalid_timestamp);
}

TEST(CanLogParserTest, RejectsInvalidCanId) {
    EXPECT_EQ(
        parse_can_log_line("vcan0 XYZ#00").error,
        CanLogParseError::invalid_id
    );
    EXPECT_EQ(
        parse_can_log_line("vcan0 20000000#00").error,
        CanLogParseError::invalid_id
    );
}

TEST(CanLogParserTest, RejectsMalformedPayload) {
    EXPECT_EQ(
        parse_can_log_line("vcan0 123#ABC").error,
        CanLogParseError::invalid_data
    );
    EXPECT_EQ(
        parse_can_log_line("vcan0 123#001122334455667788").error,
        CanLogParseError::invalid_data
    );
    EXPECT_EQ(
        parse_can_log_line("vcan0 123#GG").error,
        CanLogParseError::invalid_data
    );
}

TEST(CanLogReaderTest, SkipsBlankCommentAndMalformedLines) {
    std::istringstream input(
        "\n"
        "# replay file comment\n"
        "invalid line\n"
        "(1.000000) vcan0 100#0102\n"
        "not-a-frame\n"
        "(2.000000) vcan0 200#AA\n"
    );

    CanLogReader reader(input);
    CanFrame frame{};

    ASSERT_TRUE(reader.read_next(frame));
    EXPECT_EQ(frame.id, 0x100u);
    EXPECT_EQ(frame.dlc, 2u);
    EXPECT_EQ(reader.line_number(), 4u);
    EXPECT_EQ(reader.skipped_line_count(), 3u);

    ASSERT_TRUE(reader.read_next(frame));
    EXPECT_EQ(frame.id, 0x200u);
    EXPECT_EQ(frame.dlc, 1u);
    EXPECT_EQ(reader.line_number(), 6u);
    EXPECT_EQ(reader.skipped_line_count(), 4u);

    EXPECT_FALSE(reader.read_next(frame));
}

TEST(CanLogReaderTest, ReturnsFalseWhenInputContainsNoValidFrame) {
    std::istringstream input("invalid\nmalformed\n");
    CanLogReader reader(input);
    CanFrame frame{};

    EXPECT_FALSE(reader.read_next(frame));
    EXPECT_EQ(reader.line_number(), 2u);
    EXPECT_EQ(reader.skipped_line_count(), 2u);
}

}  // namespace
