#pragma once

#include <linux/can.h>

#include <atomic>
#include <cstdint>
#include <string>
#include <thread>

#include "stream_gateway/bounded_queue.h"
#include "stream_gateway/can_frame.h"
#include "stream_gateway/can_source.h"

namespace stream_gateway {

// Converts a raw SocketCAN frame into a gateway CanFrame: masks the id
// down to 29 bits, clamps DLC to 8 and stamps the reception time.
// Exposed for unit testing.
CanFrame convert_raw_frame(const struct can_frame& raw);

// True for plain data frames. Error frames (CAN_ERR_FLAG) and remote
// transmission requests (CAN_RTR_FLAG) are skipped by the receiver and
// counted in skipped_frame_count(). Exposed for unit testing.
bool is_data_frame(const struct can_frame& raw);

// Real-time CAN source bound to a SocketCAN interface (e.g. vcan0).
// Receives raw frames on a background thread and pushes them into the
// caller's BoundedQueue. A live interface has no EOF; the producer
// exits on request_stop() or when the consumer closes the queue.
//
// Stop mechanism trade-off: instead of adding a self-pipe/eventfd just
// to wake a blocked recvfrom, the socket is polled with a 100 ms
// timeout, giving a worst-case shutdown latency of 100 ms in exchange
// for fewer fds and simpler code.
class SocketCanSource : public CanSource {
public:
    // Resolves and binds the interface; throws std::runtime_error when
    // CAN is unavailable (non-Linux or missing CAN subsystem) or the
    // interface does not exist.
    SocketCanSource(const std::string& interface_name,
                    BoundedQueue<CanFrame>& queue);
    ~SocketCanSource() override;

    SocketCanSource(const SocketCanSource&) = delete;
    SocketCanSource& operator=(const SocketCanSource&) = delete;

    void start() override;
    void join() override;
    void request_stop() override;
    [[nodiscard]] bool running() const noexcept override;

    [[nodiscard]] std::uint64_t frames_received() const noexcept;
    [[nodiscard]] std::uint64_t skipped_frame_count() const noexcept;

private:
    void run();

    BoundedQueue<CanFrame>& queue_;
    int fd_{-1};
    std::thread worker_;

    std::atomic<bool> started_{false};
    std::atomic<bool> running_{false};
    std::atomic<bool> stop_requested_{false};
    std::atomic<std::uint64_t> frames_received_{0};
    std::atomic<std::uint64_t> skipped_frame_count_{0};
};

}  // namespace stream_gateway
