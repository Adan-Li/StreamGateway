#pragma once

#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <mutex>
#include <stdexcept>
#include <utility>
#include <vector>

namespace stream_gateway {

// A fixed-capacity blocking queue used to connect pipeline stages.
// Producers block when the queue is full, and consumers block when it is empty.
// Closing the queue wakes all waiting threads and rejects future writes.
template <typename T>
class BoundedQueue {
public:
    explicit BoundedQueue(std::size_t capacity) : storage_(capacity) {
        if (capacity == 0) {
            throw std::invalid_argument("BoundedQueue capacity must be greater than zero");
        }
    }

    BoundedQueue(const BoundedQueue&) = delete;
    BoundedQueue& operator=(const BoundedQueue&) = delete;

    bool push(const T& value) {
        std::unique_lock<std::mutex> lock(mutex_);
        not_full_.wait(lock, [this] { return closed_ || size_ < storage_.size(); });
        return push_locked(value);
    }

    bool push(T&& value) {
        std::unique_lock<std::mutex> lock(mutex_);
        not_full_.wait(lock, [this] { return closed_ || size_ < storage_.size(); });
        return push_locked(std::move(value));
    }

    template <typename Rep, typename Period>
    bool push_for(const T& value, const std::chrono::duration<Rep, Period>& timeout) {
        std::unique_lock<std::mutex> lock(mutex_);
        const bool has_space = not_full_.wait_for(
            lock,
            timeout,
            [this] { return closed_ || size_ < storage_.size(); }
        );

        if (!has_space) {
            ++dropped_timeout_count_;
            return false;
        }

        return push_locked(value);
    }

    bool try_push(const T& value) {
        std::unique_lock<std::mutex> lock(mutex_);
        if (closed_) {
            ++dropped_closed_count_;
            return false;
        }
        if (size_ == storage_.size()) {
            ++dropped_full_count_;
            return false;
        }
        return push_locked(value);
    }

    bool pop(T& value) {
        std::unique_lock<std::mutex> lock(mutex_);
        not_empty_.wait(lock, [this] { return closed_ || size_ > 0; });
        return pop_locked(value);
    }

    bool try_pop(T& value) {
        std::unique_lock<std::mutex> lock(mutex_);
        return pop_locked(value);
    }

    void close() noexcept {
        {
            std::lock_guard<std::mutex> lock(mutex_);
            closed_ = true;
        }
        not_full_.notify_all();
        not_empty_.notify_all();
    }

    [[nodiscard]] std::size_t size() const {
        std::lock_guard<std::mutex> lock(mutex_);
        return size_;
    }

    [[nodiscard]] std::size_t capacity() const noexcept {
        return storage_.size();
    }

    [[nodiscard]] bool closed() const {
        std::lock_guard<std::mutex> lock(mutex_);
        return closed_;
    }

    [[nodiscard]] std::uint64_t dropped_full_count() const {
        std::lock_guard<std::mutex> lock(mutex_);
        return dropped_full_count_;
    }

    [[nodiscard]] std::uint64_t dropped_timeout_count() const {
        std::lock_guard<std::mutex> lock(mutex_);
        return dropped_timeout_count_;
    }

    [[nodiscard]] std::uint64_t dropped_closed_count() const {
        std::lock_guard<std::mutex> lock(mutex_);
        return dropped_closed_count_;
    }

private:
    bool push_locked(const T& value) {
        if (closed_) {
            ++dropped_closed_count_;
            return false;
        }

        storage_[tail_] = value;
        tail_ = (tail_ + 1) % storage_.size();
        ++size_;
        not_empty_.notify_one();
        return true;
    }

    bool push_locked(T&& value) {
        if (closed_) {
            ++dropped_closed_count_;
            return false;
        }

        storage_[tail_] = std::move(value);
        tail_ = (tail_ + 1) % storage_.size();
        ++size_;
        not_empty_.notify_one();
        return true;
    }

    bool pop_locked(T& value) {
        if (size_ == 0) {
            return false;
        }

        value = std::move(storage_[head_]);
        head_ = (head_ + 1) % storage_.size();
        --size_;
        not_full_.notify_one();
        return true;
    }

    mutable std::mutex mutex_;
    std::condition_variable not_full_;
    std::condition_variable not_empty_;
    std::vector<T> storage_;
    std::size_t head_{0};
    std::size_t tail_{0};
    std::size_t size_{0};
    bool closed_{false};
    std::uint64_t dropped_full_count_{0};
    std::uint64_t dropped_timeout_count_{0};
    std::uint64_t dropped_closed_count_{0};
};

}  // namespace stream_gateway
