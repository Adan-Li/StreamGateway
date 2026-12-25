#include <chrono>
#include <cstdio>
#include <fstream>
#include <limits>
#include <memory>
#include <sstream>
#include <stdexcept>
#include <string>
#include <thread>

#include <gtest/gtest.h>

#include "stream_gateway/bounded_queue.h"
#include "stream_gateway/can_frame.h"
#include "stream_gateway/log_replay_source.h"

namespace {

using stream_gateway::BoundedQueue;
using stream_gateway::CanFrame;
using stream_gateway::LogReplaySource;
using stream_gateway::ReplayPacing;

std::unique_ptr<std::istream> make_input(const std::string& contents) {
    return std::make_unique<std::istringstream>(contents);
}

TEST(LogReplaySourceTest, ReplaysFramesInOrderThenClosesQueue) {
    BoundedQueue<CanFrame> queue(16);
    const std::string log =
        "# replay file comment\n"
        "(1.000000) vcan0 100#0102\n"
        "not-a-frame\n"
        "(2.000000) vcan0 200#AA\n"
        "(3.000000) vcan0 7FF#\n";

    LogReplaySource source(make_input(log), queue);
    source.start();
    source.join();

    EXPECT_TRUE(source.finished());
    EXPECT_FALSE(source.running());
    EXPECT_EQ(source.frames_pushed(), 3u);
    EXPECT_EQ(source.lines_read(), 5u);
    EXPECT_EQ(source.skipped_line_count(), 2u);
    EXPECT_TRUE(queue.closed());

    CanFrame frame{};

    ASSERT_TRUE(queue.pop(frame));
    EXPECT_EQ(frame.id, 0x100u);
    EXPECT_EQ(frame.dlc, 2u);
    EXPECT_EQ(frame.data[0], 0x01u);
    EXPECT_EQ(frame.data[1], 0x02u);

    ASSERT_TRUE(queue.pop(frame));
    EXPECT_EQ(frame.id, 0x200u);
    EXPECT_EQ(frame.dlc, 1u);
    EXPECT_EQ(frame.data[0], 0xAAu);

    ASSERT_TRUE(queue.pop(frame));
    EXPECT_EQ(frame.id, 0x7FFu);
    EXPECT_EQ(frame.dlc, 0u);

    // Queue is closed and drained: pop must report failure.
    EXPECT_FALSE(queue.pop(frame));
}

TEST(LogReplaySourceTest, ExitsWhenQueueClosedEarly) {
    BoundedQueue<CanFrame> queue(1);
    std::string log;
    for (int index = 0; index < 100; ++index) {
        log += "(1.000000) vcan0 100#00\n";
    }

    LogReplaySource source(make_input(log), queue);
    source.start();
    queue.close();
    source.join();

    EXPECT_FALSE(source.running());
    EXPECT_FALSE(source.finished());
    EXPECT_LT(source.frames_pushed(), 100u);
}

TEST(LogReplaySourceTest, EmptyLogClosesQueueImmediately) {
    BoundedQueue<CanFrame> queue(4);

    LogReplaySource source(make_input(""), queue);
    source.start();
    source.join();

    EXPECT_TRUE(source.finished());
    EXPECT_EQ(source.frames_pushed(), 0u);
    EXPECT_EQ(source.lines_read(), 0u);
    EXPECT_TRUE(queue.closed());

    CanFrame frame{};
    EXPECT_FALSE(queue.pop(frame));
}

TEST(LogReplaySourceTest, StartTwiceThrows) {
    BoundedQueue<CanFrame> queue(4);
    LogReplaySource source(make_input(""), queue);

    source.start();
    EXPECT_THROW(source.start(), std::logic_error);

    source.join();
}

TEST(LogReplaySourceTest, ThrowsForMissingFile) {
    BoundedQueue<CanFrame> queue(4);
    EXPECT_THROW(
        LogReplaySource source(std::string("no_such_replay_file.log"), queue),
        std::runtime_error
    );
}

TEST(LogReplaySourceTest, ReplaysFramesFromFilePath) {
    const std::string path = "log_replay_source_test_tmp.log";
    {
        std::ofstream out(path);
        out << "(1.000000) vcan0 123#DEADBEEF\n"
            << "garbage line\n"
            << "(2.000000) vcan0 456#00\n";
    }

    BoundedQueue<CanFrame> queue(8);
    {
        LogReplaySource source(path, queue);
        source.start();
        source.join();

        EXPECT_TRUE(source.finished());
        EXPECT_EQ(source.frames_pushed(), 2u);
        EXPECT_EQ(source.skipped_line_count(), 1u);
    }

    std::remove(path.c_str());

    CanFrame frame{};
    ASSERT_TRUE(queue.pop(frame));
    EXPECT_EQ(frame.id, 0x123u);
    EXPECT_EQ(frame.dlc, 4u);
    ASSERT_TRUE(queue.pop(frame));
    EXPECT_EQ(frame.id, 0x456u);
    EXPECT_EQ(frame.dlc, 1u);
}

// The pacing tests use generous margins so they stay stable on loaded
// machines: they assert that a wait *did* happen (lower bound well below
// the nominal gap) and, where relevant, that it *was scaled* (upper
// bound well above the scaled gap).

TEST(LogReplaySourcePacingTest, PacedReplayWaitsBetweenFrames) {
    BoundedQueue<CanFrame> queue(8);
    const std::string log =
        "(1.000000) vcan0 100#00\n"
        "(1.500000) vcan0 100#01\n";

    LogReplaySource source(make_input(log), queue, ReplayPacing{1.0});
    const auto begin = std::chrono::steady_clock::now();
    source.start();
    source.join();
    const auto elapsed = std::chrono::steady_clock::now() - begin;

    EXPECT_GE(elapsed, std::chrono::milliseconds(400));
    EXPECT_LT(elapsed, std::chrono::seconds(3));
    EXPECT_TRUE(source.finished());
    EXPECT_EQ(source.frames_pushed(), 2u);
}

TEST(LogReplaySourcePacingTest, SpeedMultiplierScalesTheWait) {
    BoundedQueue<CanFrame> queue(8);
    const std::string log =
        "(1.000000) vcan0 100#00\n"
        "(1.400000) vcan0 100#01\n";

    // Gap 0.4 s at 2x -> 0.2 s wait.
    LogReplaySource source(make_input(log), queue, ReplayPacing{2.0});
    const auto begin = std::chrono::steady_clock::now();
    source.start();
    source.join();
    const auto elapsed = std::chrono::steady_clock::now() - begin;

    EXPECT_GE(elapsed, std::chrono::milliseconds(120));
    EXPECT_LT(elapsed, std::chrono::milliseconds(900));
    EXPECT_EQ(source.frames_pushed(), 2u);
}

TEST(LogReplaySourcePacingTest, ZeroSpeedReplaysWithoutWaiting) {
    BoundedQueue<CanFrame> queue(8);
    const std::string log =
        "(1.000000) vcan0 100#00\n"
        "(101.000000) vcan0 100#01\n";

    LogReplaySource source(make_input(log), queue, ReplayPacing{0.0});
    const auto begin = std::chrono::steady_clock::now();
    source.start();
    source.join();
    const auto elapsed = std::chrono::steady_clock::now() - begin;

    EXPECT_LT(elapsed, std::chrono::milliseconds(500));
    EXPECT_TRUE(source.finished());
    EXPECT_EQ(source.frames_pushed(), 2u);
}

TEST(LogReplaySourcePacingTest, OutOfOrderTimestampsDoNotWait) {
    BoundedQueue<CanFrame> queue(8);
    const std::string log =
        "(2.000000) vcan0 100#00\n"
        "(1.000000) vcan0 100#01\n";

    LogReplaySource source(make_input(log), queue, ReplayPacing{1.0});
    const auto begin = std::chrono::steady_clock::now();
    source.start();
    source.join();
    const auto elapsed = std::chrono::steady_clock::now() - begin;

    EXPECT_LT(elapsed, std::chrono::milliseconds(500));
    EXPECT_TRUE(source.finished());
    EXPECT_EQ(source.frames_pushed(), 2u);
}

TEST(LogReplaySourcePacingTest, UnstampedLinesReplayWithoutWaiting) {
    BoundedQueue<CanFrame> queue(8);
    const std::string log =
        "vcan0 100#00\n"
        "vcan0 100#01\n";

    LogReplaySource source(make_input(log), queue, ReplayPacing{1.0});
    const auto begin = std::chrono::steady_clock::now();
    source.start();
    source.join();
    const auto elapsed = std::chrono::steady_clock::now() - begin;

    EXPECT_LT(elapsed, std::chrono::milliseconds(500));
    EXPECT_EQ(source.frames_pushed(), 2u);
}

TEST(LogReplaySourcePacingTest, RequestStopInterruptsPacingSleep) {
    BoundedQueue<CanFrame> queue(8);
    const std::string log =
        "(1.000000) vcan0 100#00\n"
        "(11.000000) vcan0 100#01\n"
        "(21.000000) vcan0 100#02\n";

    LogReplaySource source(make_input(log), queue, ReplayPacing{1.0});
    source.start();
    std::this_thread::sleep_for(std::chrono::milliseconds(50));
    source.request_stop();

    const auto begin = std::chrono::steady_clock::now();
    source.join();
    const auto elapsed = std::chrono::steady_clock::now() - begin;

    // Without the interrupt this log would take 20 s of pacing sleeps.
    EXPECT_LT(elapsed, std::chrono::seconds(2));
    EXPECT_TRUE(source.stop_requested());
    EXPECT_FALSE(source.running());
    EXPECT_FALSE(source.finished());
    EXPECT_TRUE(queue.closed());
    EXPECT_LT(source.frames_pushed(), 3u);

    CanFrame frame{};
    while (queue.try_pop(frame)) {
    }
    EXPECT_FALSE(queue.pop(frame));  // drained and closed
}

TEST(LogReplaySourcePacingTest, RejectsInvalidSpeedMultiplier) {
    BoundedQueue<CanFrame> queue(8);
    EXPECT_THROW(
        LogReplaySource source(make_input(""), queue, ReplayPacing{-1.0}),
        std::invalid_argument
    );
    EXPECT_THROW(
        LogReplaySource source(make_input(""), queue, ReplayPacing{
                                     std::numeric_limits<double>::quiet_NaN()}),
        std::invalid_argument
    );
}

}  // namespace
