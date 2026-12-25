#include "stream_gateway/log_replay_source.h"

#include <chrono>
#include <cmath>
#include <fstream>
#include <utility>

namespace stream_gateway {

LogReplaySource::LogReplaySource(std::unique_ptr<std::istream> input,
                                 BoundedQueue<CanFrame>& queue,
                                 const ReplayPacing& pacing)
    : owned_input_(std::move(input)),
      reader_(*owned_input_),
      queue_(queue),
      pacing_(pacing) {
    if (owned_input_ == nullptr || !(*owned_input_)) {
        throw std::invalid_argument("LogReplaySource requires a readable input stream");
    }
    if (!std::isfinite(pacing_.speed_multiplier) || pacing_.speed_multiplier < 0.0) {
        throw std::invalid_argument(
            "ReplayPacing speed_multiplier must be a finite value >= 0");
    }
}

LogReplaySource::LogReplaySource(const std::string& log_path,
                                 BoundedQueue<CanFrame>& queue,
                                 const ReplayPacing& pacing)
    : LogReplaySource(open_file(log_path), queue, pacing) {}

LogReplaySource::~LogReplaySource() {
    request_stop();
    join();
}

std::unique_ptr<std::istream> LogReplaySource::open_file(const std::string& log_path) {
    auto file = std::make_unique<std::ifstream>(log_path);
    if (!(*file)) {
        throw std::runtime_error("LogReplaySource failed to open log file: " + log_path);
    }
    return file;
}

void LogReplaySource::start() {
    if (started_.exchange(true, std::memory_order_acq_rel)) {
        throw std::logic_error("LogReplaySource::start called more than once");
    }

    running_.store(true, std::memory_order_release);
    worker_ = std::thread(&LogReplaySource::run, this);
}

void LogReplaySource::join() {
    if (worker_.joinable()) {
        worker_.join();
    }
}

void LogReplaySource::request_stop() {
    {
        std::lock_guard<std::mutex> lock(stop_mutex_);
        stop_requested_ = true;
    }
    stop_cv_.notify_all();
}

bool LogReplaySource::stop_requested() const {
    std::lock_guard<std::mutex> lock(stop_mutex_);
    return stop_requested_;
}

bool LogReplaySource::pace_before_push(const CanFrame& frame) {
    const double timestamp =
        std::chrono::duration<double>(frame.timestamp.time_since_epoch()).count();

    if (!have_last_timestamp_) {
        have_last_timestamp_ = true;
        last_timestamp_seconds_ = timestamp;
        return !stop_requested();
    }

    const double gap = timestamp - last_timestamp_seconds_;
    last_timestamp_seconds_ = timestamp;

    if (pacing_.speed_multiplier == 0.0 || gap <= 0.0) {
        // Unpaced replay, or an out-of-order/duplicate timestamp: never wait.
        return !stop_requested();
    }

    const auto wait = std::chrono::duration<double>(gap / pacing_.speed_multiplier);
    std::unique_lock<std::mutex> lock(stop_mutex_);
    // Predicate form returns false on timeout, i.e. "keep going".
    return !stop_cv_.wait_for(lock, wait, [this] { return stop_requested_; });
}

bool LogReplaySource::running() const noexcept {
    return running_.load(std::memory_order_acquire);
}

bool LogReplaySource::finished() const noexcept {
    return finished_.load(std::memory_order_acquire);
}

std::uint64_t LogReplaySource::frames_pushed() const noexcept {
    return frames_pushed_.load(std::memory_order_acquire);
}

std::size_t LogReplaySource::lines_read() const noexcept {
    return reader_.line_number();
}

std::size_t LogReplaySource::skipped_line_count() const noexcept {
    return reader_.skipped_line_count();
}

void LogReplaySource::run() {
    CanFrame frame{};
    while (reader_.read_next(frame)) {
        if (!pace_before_push(frame)) {
            // Stop requested: close the queue so downstream consumers
            // terminate, but do not claim EOF completion.
            queue_.close();
            running_.store(false, std::memory_order_release);
            return;
        }

        if (!queue_.push(frame)) {
            // Queue was closed by the consumer side; abort without closing
            // it again and without claiming EOF completion.
            running_.store(false, std::memory_order_release);
            return;
        }
        frames_pushed_.fetch_add(1, std::memory_order_acq_rel);
    }

    // EOF: close the queue so downstream consumers drain and terminate.
    queue_.close();
    finished_.store(true, std::memory_order_release);
    running_.store(false, std::memory_order_release);
}

}  // namespace stream_gateway
