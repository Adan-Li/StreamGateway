#pragma once

#include <cstdint>

namespace stream_gateway {

// Minimal RAII wrapper around a Linux eventfd. Producers call notify()
// (non-blocking, safe to invoke from any thread); the broker's epoll
// loop waits on fd() and drains the counter after wake-up.
class EventFdNotifier {
public:
    EventFdNotifier();
    ~EventFdNotifier();

    EventFdNotifier(const EventFdNotifier&) = delete;
    EventFdNotifier& operator=(const EventFdNotifier&) = delete;

    [[nodiscard]] int fd() const noexcept;

    // Increments the counter; never blocks.
    void notify() noexcept;

    // Reads and returns the accumulated counter, or 0 on EAGAIN.
    [[nodiscard]] std::uint64_t drain() noexcept;

private:
    int fd_;
};

}  // namespace stream_gateway
