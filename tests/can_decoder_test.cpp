#include <cstdint>

#include <gtest/gtest.h>

#include "stream_gateway/can_decoder.h"
#include "stream_gateway/can_frame.h"
#include "stream_gateway/signal.h"

namespace {

using stream_gateway::CanFrame;
using stream_gateway::SignalDatabase;
using stream_gateway::SignalQuality;
using stream_gateway::SignalSpec;
using stream_gateway::SignalUpdate;
using stream_gateway::decode_frame;
using stream_gateway::make_default_signal_database;

CanFrame make_frame(std::uint32_t id, std::initializer_list<std::uint8_t> bytes) {
    CanFrame frame{};
    frame.id = id;
    frame.dlc = static_cast<std::uint8_t>(bytes.size());
    std::uint8_t index = 0;
    for (const std::uint8_t byte : bytes) {
        frame.data[index++] = byte;
    }
    frame.timestamp = std::chrono::steady_clock::now();
    return frame;
}

const SignalUpdate* find_signal(const std::vector<SignalUpdate>& updates,
                                const std::string& name) {
    for (const auto& update : updates) {
        if (update.signal_name == name) {
            return &update;
        }
    }
    return nullptr;
}

TEST(CanDecoderTest, DecodesAllSignalsFromVehicleStateFrame) {
    const SignalDatabase database = make_default_signal_database();
    // speed raw = 0x03E8 = 1000 -> 100.0 km/h; battery 80%; door bits 0x05.
    const CanFrame frame = make_frame(0x100, {0xE8, 0x03, 80, 0x05});

    const auto updates = decode_frame(frame, database);

    ASSERT_EQ(updates.size(), 3u);

    const SignalUpdate* speed = find_signal(updates, "vehicle_speed");
    ASSERT_NE(speed, nullptr);
    EXPECT_DOUBLE_EQ(speed->value.value, 100.0);
    EXPECT_EQ(speed->value.quality, SignalQuality::good);
    EXPECT_FALSE(speed->is_alert);

    const SignalUpdate* battery = find_signal(updates, "battery_level");
    ASSERT_NE(battery, nullptr);
    EXPECT_DOUBLE_EQ(battery->value.value, 80.0);
    EXPECT_EQ(battery->value.quality, SignalQuality::good);

    const SignalUpdate* door = find_signal(updates, "door_status");
    ASSERT_NE(door, nullptr);
    EXPECT_DOUBLE_EQ(door->value.value, 5.0);
}

TEST(CanDecoderTest, MarksOutOfRangeValueInvalid) {
    const SignalDatabase database = make_default_signal_database();
    // Battery raw 150 exceeds the 0..100 range.
    const CanFrame frame = make_frame(0x100, {0x00, 0x00, 150, 0x00});

    const auto updates = decode_frame(frame, database);

    const SignalUpdate* battery = find_signal(updates, "battery_level");
    ASSERT_NE(battery, nullptr);
    EXPECT_EQ(battery->value.quality, SignalQuality::invalid);
}

TEST(CanDecoderTest, DecodesAlertFrameAsAlert) {
    const SignalDatabase database = make_default_signal_database();
    const CanFrame frame = make_frame(0x200, {0x01});

    const auto updates = decode_frame(frame, database);

    ASSERT_EQ(updates.size(), 1u);
    EXPECT_EQ(updates[0].signal_name, "alert_code");
    EXPECT_DOUBLE_EQ(updates[0].value.value, 1.0);
    EXPECT_TRUE(updates[0].is_alert);
}

TEST(CanDecoderTest, IgnoresUnknownFrameId) {
    const SignalDatabase database = make_default_signal_database();
    const CanFrame frame = make_frame(0x999, {0x01, 0x02});

    EXPECT_TRUE(decode_frame(frame, database).empty());
}

TEST(CanDecoderTest, SkipsSpecWhenFrameIsTooShort) {
    SignalDatabase database;
    database.add(SignalSpec{0x300, 2, 2, "late_signal", 1.0, 0.0, 0.0, 1000.0, false});

    const CanFrame frame = make_frame(0x300, {0x01});

    EXPECT_TRUE(decode_frame(frame, database).empty());
}

TEST(CanDecoderTest, ScalesValueWithOffsetAndScale) {
    SignalDatabase database;
    database.add(SignalSpec{0x300, 0, 1, "temp", 0.5, -40.0, -40.0, 87.5, false});

    const CanFrame frame = make_frame(0x300, {100});  // 100*0.5 - 40 = 10.0

    const auto updates = decode_frame(frame, database);
    ASSERT_EQ(updates.size(), 1u);
    EXPECT_DOUBLE_EQ(updates[0].value.value, 10.0);
    EXPECT_EQ(updates[0].value.quality, SignalQuality::good);
}

}  // namespace
