#pragma once

namespace stream_gateway {

// Common lifecycle for CAN frame producers (log replay, SocketCAN, ...).
// Implementations push CanFrames into a BoundedQueue<CanFrame> owned by the
// caller; the decoder thread only ever sees the queue, so sources are
// interchangeable at the wiring level.
//
// Contract:
//   - start() spawns the producer thread (throws std::logic_error if
//     called twice).
//   - request_stop() is thread-safe and must make the producer exit
//     promptly; on stop the implementation closes its queue so
//     downstream consumers terminate.
//   - join() waits for thread exit.
//   - running() reflects the producer thread state.
class CanSource {
public:
    virtual ~CanSource() = default;

    virtual void start() = 0;
    virtual void join() = 0;
    virtual void request_stop() = 0;
    [[nodiscard]] virtual bool running() const noexcept = 0;
};

}  // namespace stream_gateway
