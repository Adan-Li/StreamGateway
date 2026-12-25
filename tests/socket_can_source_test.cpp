#include <net/if.h>
#include <sys/ioctl.h>
#include <sys/socket.h>
#include <unistd.h>

#include <chrono>
#include <cstdint>
#include <cstring>
#include <memory>
#include <thread>

#include <gtest/gtest.h>

#include "stream_gateway/bounded_queue.h"
#include "stream_gateway/can_frame.h"
#include "stream_gateway/socket_can_source.h"

namespace {

using stream_gateway::BoundedQueue;
using stream_gateway::CanFrame;
using stream_gateway::SocketCanSource;
using stream_gateway::convert_raw_frame;
using stream_gateway::is_data_frame;

TEST(SocketCanConversionTest, ConvertsStandardFrame) {
    struct can_frame raw{};
    raw.can_id = 0x123;
    raw.can_dlc = 4;
    raw.data[0] = 0xDE;
    raw.data[1] = 0xAD;
    raw.data[2] = 0xBE;
    raw.data[3] = 0xEF;

    const CanFrame frame = convert_raw_frame(raw);

    EXPECT_EQ(frame.id, 0x123u);
    EXPECT_EQ(frame.dlc, 4u);
    EXPECT_EQ(frame.data[0], 0xDEu);
    EXPECT_EQ(frame.data[3], 0xEFu);
    EXPECT_GT(frame.timestamp, CanFrame{}.timestamp);
}

TEST(SocketCanConversionTest, MasksExtendedIdToTwentyNineBits) {
    struct can_frame raw{};
    raw.can_id = 0x1ABCDE23u | CAN_EFF_FLAG;
    raw.can_dlc = 0;

    const CanFrame frame = convert_raw_frame(raw);

    EXPECT_EQ(frame.id, 0x1ABCDE23u);
    EXPECT_EQ(frame.dlc, 0u);
}

TEST(SocketCanConversionTest, ClampsDlcAboveEight) {
    struct can_frame raw{};
    raw.can_id = 0x100;
    raw.can_dlc = 15;  // out-of-spec value; receiver must stay within 8

    EXPECT_EQ(convert_raw_frame(raw).dlc, 8u);
}

TEST(SocketCanConversionTest, ClassifiesErrorAndRtrFramesAsNonData) {
    struct can_frame raw{};
    raw.can_id = 0x123;
    raw.can_dlc = 1;
    EXPECT_TRUE(is_data_frame(raw));

    raw.can_id = 0x123 | CAN_ERR_FLAG;
    EXPECT_FALSE(is_data_frame(raw));

    raw.can_id = 0x123 | CAN_RTR_FLAG;
    EXPECT_FALSE(is_data_frame(raw));
}

TEST(SocketCanSourceTest, ThrowsForMissingInterface) {
    BoundedQueue<CanFrame> queue(8);
    EXPECT_THROW(
        SocketCanSource source("sg_no_such_iface0", queue),
        std::runtime_error
    );
}

// Integration test: runs only on a machine with a configured vcan0
// (e.g. `sudo ip link add dev vcan0 type vcan && sudo ip link set up vcan0`).
// vcan is a virtual bus, so a frame sent from a second raw socket is
// received by every socket bound to the interface, including the source.
TEST(SocketCanSourceTest, ReceivesFramesFromVcan) {
    BoundedQueue<CanFrame> queue(16);
    std::unique_ptr<SocketCanSource> source;
    try {
        source = std::make_unique<SocketCanSource>("vcan0", queue);
    } catch (const std::runtime_error& error) {
        GTEST_SKIP() << "vcan0 unavailable: " << error.what();
    }
    source->start();

    const int tx = ::socket(PF_CAN, SOCK_RAW, CAN_RAW);
    ASSERT_GE(tx, 0);
    ifreq request{};
    std::strncpy(request.ifr_name, "vcan0", IFNAMSIZ - 1);
    ASSERT_EQ(::ioctl(tx, SIOCGIFINDEX, &request), 0);
    sockaddr_can address{};
    address.can_family = AF_CAN;
    address.can_ifindex = request.ifr_ifindex;
    ASSERT_EQ(::bind(tx, reinterpret_cast<sockaddr*>(&address), sizeof(address)), 0);

    struct can_frame raw{};
    raw.can_id = 0x321;
    raw.can_dlc = 2;
    raw.data[0] = 0x01;
    raw.data[1] = 0x02;
    ASSERT_EQ(::send(tx, &raw, sizeof(raw), 0),
              static_cast<ssize_t>(sizeof(raw)));

    CanFrame frame{};
    bool received = false;
    for (int attempt = 0; attempt < 200 && !received; ++attempt) {
        if (queue.try_pop(frame)) {
            received = true;
        } else {
            std::this_thread::sleep_for(std::chrono::milliseconds(5));
        }
    }

    ASSERT_TRUE(received);
    EXPECT_EQ(frame.id, 0x321u);
    EXPECT_EQ(frame.dlc, 2u);
    EXPECT_EQ(frame.data[0], 0x01u);
    EXPECT_EQ(frame.data[1], 0x02u);
    EXPECT_EQ(source->frames_received(), 1u);

    source->request_stop();
    source->join();
    EXPECT_FALSE(source->running());
    EXPECT_TRUE(queue.closed());

    ::close(tx);
}

}  // namespace
