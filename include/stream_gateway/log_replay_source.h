#pragma once

#include <atomic>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <istream>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <string>
#include <thread>

#include "stream_gateway/bounded_queue.h"
#include "stream_gateway/can_frame.h"
#include "stream_gateway/can_log_reader.h"
#include "stream_gateway/can_source.h"

namespace stream_gateway {

// Timestamp-based replay pacing. speed_multiplier scales wall-clock wait:
// a frame gap of 1 s at 2x replay becomes a 0.5 s sleep.
//   0.0  - no timing control, push as fast as the consumer drains (default)
//   1.0  - real time
//   >1.0 - fast forward; 0<x<1 - slow motion
struct ReplayPacing {
    double speed_multiplier{0.0};
};

// Background producer that replays CAN log frames into a BoundedQueue.
//
// Ownership: the source owns the input stream (file or in-memory), so the
// reader stays valid for the lifetime of the worker thread.
//
// Lifecycle: call start() once, then either join() to wait for natural
// completion, call request_stop() to abort (interrupts pacing sleeps), or
// close the queue from the consumer side to abort early. The destructor
// requests stop and joins the worker if it is still running.
//
// Exit conditions (worker thread ends in all cases):
//   - EOF: all remaining frames are flushed, then the queue is closed so
//     downstream consumers can drain and terminate; finished() is true.
//   - request_stop(): the current pacing sleep (if any) is interrupted,
//     the queue is closed so downstream consumers terminate, and the worker
//     exits; finished() is false (EOF was not reached).
//   - Queue closed early: the next push() fails and the worker exits;
//     finished() is false (EOF was not reached).
//
// Pacing caveat: gaps come from differences of the log's own timestamps.
// Lines without a timestamp decode to "now", so mixing stamped and
// un-stamped lines produces near-zero gaps after the first frame.
class LogReplaySource : public CanSource {
public:
    // Takes ownership of an already-opened input stream.
    LogReplaySource(std::unique_ptr<std::istream> input,
                    BoundedQueue<CanFrame>& queue,
                    const ReplayPacing& pacing = {});

    // Opens a log file from disk; throws std::runtime_error on failure.
    LogReplaySource(const std::string& log_path, BoundedQueue<CanFrame>& queue,
                    const ReplayPacing& pacing = {});

    ~LogReplaySource();

    LogReplaySource(const LogReplaySource&) = delete;
    LogReplaySource& operator=(const LogReplaySource&) = delete;

    // Spawns the worker thread. Throws std::logic_error if already started.
    void start() override;

    // Waits for the worker thread to exit. Returns immediately if it already
    // has. Callers must ensure the queue is drained or closed, otherwise the
    // worker may still be blocked on a full queue.
    void join() override;

    // Thread-safe: interrupts any pacing sleep and makes the worker exit.
    void request_stop() override;
    [[nodiscard]] bool stop_requested() const;

    [[nodiscard]] bool running() const noexcept override;
    // True only when the worker reached EOF and closed the queue itself.
    [[nodiscard]] bool finished() const noexcept;

    [[nodiscard]] std::uint64_t frames_pushed() const noexcept;
    [[nodiscard]] std::size_t lines_read() const noexcept;
    [[nodiscard]] std::size_t skipped_line_count() const noexcept;

private:
    static std::unique_ptr<std::istream> open_file(const std::string& log_path);

    void run();
    // Sleeps according to the gap between this frame and the previous one.
    // Returns false when stop was requested (caller must exit).
    bool pace_before_push(const CanFrame& frame);

    std::unique_ptr<std::istream> owned_input_;
    CanLogReader reader_;
    BoundedQueue<CanFrame>& queue_;
    ReplayPacing pacing_;
    std::thread worker_;

    std::atomic<bool> started_{false};
    std::atomic<bool> running_{false};
    std::atomic<bool> finished_{false};
    std::atomic<std::uint64_t> frames_pushed_{0};

    mutable std::mutex stop_mutex_;
    std::condition_variable stop_cv_;
    bool stop_requested_{false};

    double last_timestamp_seconds_{0.0};
    bool have_last_timestamp_{false};
};

}  // namespace stream_gateway
