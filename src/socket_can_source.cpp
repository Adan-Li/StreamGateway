#include "stream_gateway/socket_can_source.h"

#include <net/if.h>
#include <sys/ioctl.h>
#include <sys/poll.h>
#include <sys/socket.h>
#include <unistd.h>

#include <algorithm>
#include <cerrno>
#include <chrono>
#include <cstring>
#include <stdexcept>
#include <thread>

namespace stream_gateway {
namespace {

constexpr int kPollTimeoutMs = 100;

std::string context(const std::string& interface_name) {
    return "SocketCanSource(" + interface_name + "): ";
}

}  // namespace

CanFrame convert_raw_frame(const struct can_frame& raw) {
    CanFrame frame{};
    frame.id = raw.can_id & CAN_EFF_MASK;
    frame.dlc = raw.can_dlc > 8 ? 8 : raw.can_dlc;
    std::copy_n(raw.data, frame.dlc, frame.data.begin());
    frame.timestamp = std::chrono::steady_clock::now();
    return frame;
}

bool is_data_frame(const struct can_frame& raw) {
    return (raw.can_id & (CAN_ERR_FLAG | CAN_RTR_FLAG)) == 0;
}

SocketCanSource::SocketCanSource(const std::string& interface_name,
                                 BoundedQueue<CanFrame>& queue)
    : queue_(queue) {
    fd_ = ::socket(PF_CAN, SOCK_RAW | SOCK_CLOEXEC, CAN_RAW);
    if (fd_ < 0) {
        throw std::runtime_error(
            context(interface_name) + "socket(PF_CAN) failed: " +
            std::strerror(errno) +
            " (CAN support requires a Linux kernel with the CAN subsystem)");
    }

    ifreq request{};
    std::strncpy(request.ifr_name, interface_name.c_str(), IFNAMSIZ - 1);
    if (::ioctl(fd_, SIOCGIFINDEX, &request) < 0) {
        const std::string reason = std::strerror(errno);
        ::close(fd_);
        fd_ = -1;
        throw std::runtime_error(context(interface_name) +
                                 "interface not found: " + reason);
    }

    sockaddr_can address{};
    address.can_family = AF_CAN;
    address.can_ifindex = request.ifr_ifindex;
    if (::bind(fd_, reinterpret_cast<sockaddr*>(&address), sizeof(address)) < 0) {
        const std::string reason = std::strerror(errno);
        ::close(fd_);
        fd_ = -1;
        throw std::runtime_error(context(interface_name) +
                                 "bind() failed: " + reason);
    }
}

SocketCanSource::~SocketCanSource() {
    request_stop();
    join();
    if (fd_ >= 0) {
        ::close(fd_);
    }
}

void SocketCanSource::start() {
    if (started_.exchange(true, std::memory_order_acq_rel)) {
        throw std::logic_error("SocketCanSource::start called more than once");
    }
    running_.store(true, std::memory_order_release);
    worker_ = std::thread(&SocketCanSource::run, this);
}

void SocketCanSource::join() {
    if (worker_.joinable()) {
        worker_.join();
    }
}

void SocketCanSource::request_stop() {
    stop_requested_.store(true, std::memory_order_release);
}

bool SocketCanSource::running() const noexcept {
    return running_.load(std::memory_order_acquire);
}

std::uint64_t SocketCanSource::frames_received() const noexcept {
    return frames_received_.load(std::memory_order_acquire);
}

std::uint64_t SocketCanSource::skipped_frame_count() const noexcept {
    return skipped_frame_count_.load(std::memory_order_acquire);
}

void SocketCanSource::run() {
    while (!stop_requested_.load(std::memory_order_acquire)) {
        pollfd descriptor{fd_, POLLIN, 0};
        const int ready = ::poll(&descriptor, 1, kPollTimeoutMs);
        if (ready <= 0) {
            continue;  // timeout (stop check above) or EINTR
        }
        if ((descriptor.revents & (POLLERR | POLLHUP | POLLNVAL)) != 0) {
            break;  // interface went down or socket is unusable
        }

        for (;;) {  // drain everything currently queued
            struct can_frame raw{};
            const ssize_t received = ::recv(fd_, &raw, sizeof(raw), MSG_DONTWAIT);
            if (received < 0) {
                if (errno == EAGAIN || errno == EWOULDBLOCK) {
                    break;  // drained
                }
                if (errno == EINTR) {
                    continue;
                }
                stop_requested_.store(true, std::memory_order_release);
                break;
            }
            if (received != static_cast<ssize_t>(sizeof(raw))) {
                skipped_frame_count_.fetch_add(1, std::memory_order_acq_rel);
                continue;
            }
            if (!is_data_frame(raw)) {
                skipped_frame_count_.fetch_add(1, std::memory_order_acq_rel);
                continue;
            }

            if (!queue_.push(convert_raw_frame(raw))) {
                // Consumer closed the queue: exit without closing it again.
                running_.store(false, std::memory_order_release);
                return;
            }
            frames_received_.fetch_add(1, std::memory_order_acq_rel);
        }
    }

    // Stop requested or interface error: close the queue so the decoder
    // thread terminates as well.
    queue_.close();
    running_.store(false, std::memory_order_release);
}

}  // namespace stream_gateway
