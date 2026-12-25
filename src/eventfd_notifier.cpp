#include "stream_gateway/eventfd_notifier.h"

#include <sys/eventfd.h>
#include <unistd.h>

#include <cerrno>
#include <stdexcept>

namespace stream_gateway {

EventFdNotifier::EventFdNotifier() : fd_(::eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC)) {
    if (fd_ < 0) {
        throw std::runtime_error("EventFdNotifier: eventfd creation failed");
    }
}

EventFdNotifier::~EventFdNotifier() {
    if (fd_ >= 0) {
        ::close(fd_);
    }
}

int EventFdNotifier::fd() const noexcept {
    return fd_;
}

void EventFdNotifier::notify() noexcept {
    const std::uint64_t one = 1;
    // EAGAIN only means the counter would overflow; the pending wake is
    // still there, so losing one increment is harmless.
    if (::write(fd_, &one, sizeof(one)) < 0 && errno != EAGAIN) {
        // fd closed underneath us; nothing sensible to do in a notifier.
    }
}

std::uint64_t EventFdNotifier::drain() noexcept {
    std::uint64_t count = 0;
    if (::read(fd_, &count, sizeof(count)) < 0) {
        return 0;
    }
    return count;
}

}  // namespace stream_gateway
