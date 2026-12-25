#include <atomic>
#include <chrono>
#include <thread>

#include <gtest/gtest.h>

#include "stream_gateway/bounded_queue.h"
#include "stream_gateway/can_frame.h"

namespace {

using stream_gateway::BoundedQueue;
using stream_gateway::CanFrame;

CanFrame make_frame(std::uint32_t id = 0x123) {
    CanFrame frame{};
    frame.id = id;
    frame.dlc = 2;
    frame.data = {0x01, 0x02};
    frame.timestamp = std::chrono::steady_clock::now();
    return frame;
}

TEST(BoundedQueueTest, InitializesEmptyWithFixedCapacity) {
    BoundedQueue<CanFrame> queue(4);

    EXPECT_EQ(queue.capacity(), 4);
    EXPECT_EQ(queue.size(), 0);
    EXPECT_FALSE(queue.closed());
}

TEST(BoundedQueueTest, PushAndPopPreservesFrame) {
    BoundedQueue<CanFrame> queue(2);
    const CanFrame input = make_frame();

    ASSERT_TRUE(queue.push(input));

    CanFrame output{};
    ASSERT_TRUE(queue.pop(output));

    EXPECT_EQ(output.id, input.id);
    EXPECT_EQ(output.dlc, input.dlc);
    EXPECT_EQ(output.data, input.data);
    EXPECT_EQ(queue.size(), 0);
}

TEST(BoundedQueueTest, ProducerBlocksUntilConsumerMakesRoom) {
    BoundedQueue<CanFrame> queue(1);

    ASSERT_TRUE(queue.push(make_frame(0x100)));

    std::atomic<bool> push_result{false};
    std::thread producer([&queue, &push_result] {
        push_result.store(queue.push(make_frame(0x200)));
    });

    std::this_thread::sleep_for(std::chrono::milliseconds(20));
    EXPECT_FALSE(push_result.load());
    EXPECT_EQ(queue.size(), 1);

    CanFrame output{};
    ASSERT_TRUE(queue.pop(output));
    EXPECT_EQ(output.id, 0x100u);

    producer.join();
    EXPECT_TRUE(push_result.load());
    EXPECT_EQ(queue.size(), 1);
}

TEST(BoundedQueueTest, TryPushFailsWhenQueueIsFullAndRecordsMetric) {
    BoundedQueue<CanFrame> queue(1);

    ASSERT_TRUE(queue.try_push(make_frame(0x100)));
    EXPECT_FALSE(queue.try_push(make_frame(0x200)));

    EXPECT_EQ(queue.dropped_full_count(), 1);
    EXPECT_EQ(queue.size(), 1);
}

TEST(BoundedQueueTest, TimedPushFailsAfterTimeoutAndRecordsMetric) {
    BoundedQueue<CanFrame> queue(1);
    ASSERT_TRUE(queue.push(make_frame(0x100)));

    const auto start = std::chrono::steady_clock::now();
    EXPECT_FALSE(queue.push_for(make_frame(0x200), std::chrono::milliseconds(10)));
    const auto elapsed = std::chrono::steady_clock::now() - start;

    EXPECT_GE(elapsed, std::chrono::milliseconds(10));
    EXPECT_EQ(queue.dropped_timeout_count(), 1);
    EXPECT_EQ(queue.size(), 1);
}

TEST(BoundedQueueTest, CloseUnblocksWaitingConsumer) {
    BoundedQueue<CanFrame> queue(1);

    std::atomic<bool> pop_result{true};
    std::thread consumer([&queue, &pop_result] {
        CanFrame output{};
        pop_result.store(queue.pop(output));
    });

    std::this_thread::sleep_for(std::chrono::milliseconds(20));
    queue.close();
    consumer.join();

    EXPECT_FALSE(pop_result.load());
    EXPECT_TRUE(queue.closed());
}

TEST(BoundedQueueTest, CloseRejectsNewPushAndRecordsMetric) {
    BoundedQueue<CanFrame> queue(1);
    queue.close();

    EXPECT_FALSE(queue.push(make_frame()));
    EXPECT_EQ(queue.dropped_closed_count(), 1);
    EXPECT_EQ(queue.size(), 0);
}

}  // namespace
