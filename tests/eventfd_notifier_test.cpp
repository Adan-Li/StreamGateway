#include <poll.h>

#include <gtest/gtest.h>

#include "stream_gateway/eventfd_notifier.h"

namespace {

using stream_gateway::EventFdNotifier;

TEST(EventFdNotifierTest, NotifyMakesFdReadable) {
    EventFdNotifier notifier;

    EXPECT_EQ(notifier.drain(), 0u);

    notifier.notify();
    pollfd descriptor{notifier.fd(), POLLIN, 0};
    ASSERT_EQ(::poll(&descriptor, 1, 1000), 1);
    EXPECT_EQ(notifier.drain(), 1u);
    EXPECT_EQ(notifier.drain(), 0u);
}

TEST(EventFdNotifierTest, CoalescesMultipleNotifications) {
    EventFdNotifier notifier;

    notifier.notify();
    notifier.notify();
    notifier.notify();

    EXPECT_EQ(notifier.drain(), 3u);
}

}  // namespace
