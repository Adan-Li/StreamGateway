#include "stream_gateway/broker.h"

#include <arpa/inet.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <sys/epoll.h>
#include <sys/socket.h>
#include <sys/timerfd.h>
#include <unistd.h>

#include <cerrno>
#include <charconv>
#include <cstdio>
#include <stdexcept>
#include <system_error>

namespace stream_gateway {
namespace {

constexpr int kMaxEvents = 64;

// Strict unsigned parse: rejects empty input, trailing garbage and
// overflow. Returns false instead of throwing so malformed client input
// becomes a protocol error, not a crash path.
bool parse_u64(std::string_view text, std::uint64_t& out) {
    if (text.empty()) {
        return false;
    }
    const auto result = std::from_chars(text.data(), text.data() + text.size(), out);
    return result.ec == std::errc{} && result.ptr == text.data() + text.size();
}

void set_nonblocking(int fd) {
    const int flags = ::fcntl(fd, F_GETFL, 0);
    if (flags < 0 || ::fcntl(fd, F_SETFL, flags | O_NONBLOCK) < 0) {
        throw std::runtime_error("Broker: fcntl(O_NONBLOCK) failed");
    }
}

std::string format_update(const SignalUpdate& update,
                          std::chrono::steady_clock::time_point now) {
    const auto age_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                            now - update.value.updated_at)
                            .count();

    char buffer[512];
    const int length = std::snprintf(
        buffer, sizeof(buffer), "UPD %s %.10g %s %lld %llu\n",
        update.signal_name.c_str(), update.value.value,
        std::string(to_string(update.value.quality)).c_str(),
        static_cast<long long>(age_ms),
        static_cast<unsigned long long>(update.value.sequence));
    return std::string(buffer, static_cast<std::size_t>(length));
}

}  // namespace

Broker::Broker(std::uint16_t port, const BrokerConfig& config,
               SignalRepository& repository,
               BoundedQueue<SignalUpdate>& update_queue,
               EventFdNotifier& notifier)
    : repository_(repository),
      update_queue_(update_queue),
      notifier_(notifier),
      config_(config) {
    listen_fd_ = ::socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0);
    if (listen_fd_ < 0) {
        throw std::runtime_error("Broker: socket() failed");
    }

    int reuse = 1;
    ::setsockopt(listen_fd_, SOL_SOCKET, SO_REUSEADDR, &reuse, sizeof(reuse));

    sockaddr_in address{};
    address.sin_family = AF_INET;
    address.sin_addr.s_addr = htonl(INADDR_ANY);
    address.sin_port = htons(port);
    if (::bind(listen_fd_, reinterpret_cast<sockaddr*>(&address),
               sizeof(address)) < 0) {
        ::close(listen_fd_);
        listen_fd_ = -1;
        throw std::runtime_error("Broker: bind() failed");
    }
    if (::listen(listen_fd_, 128) < 0) {
        ::close(listen_fd_);
        listen_fd_ = -1;
        throw std::runtime_error("Broker: listen() failed");
    }

    sockaddr_in bound{};
    socklen_t bound_length = sizeof(bound);
    if (::getsockname(listen_fd_, reinterpret_cast<sockaddr*>(&bound),
                      &bound_length) == 0) {
        bound_port_ = ntohs(bound.sin_port);
    }

    set_nonblocking(listen_fd_);

    epoll_fd_ = ::epoll_create1(EPOLL_CLOEXEC);
    if (epoll_fd_ < 0) {
        throw std::runtime_error("Broker: epoll_create1() failed");
    }
    timer_fd_ = ::timerfd_create(CLOCK_MONOTONIC, TFD_NONBLOCK | TFD_CLOEXEC);
    if (timer_fd_ < 0) {
        throw std::runtime_error("Broker: timerfd_create() failed");
    }
}

Broker::~Broker() {
    stop();
    join();
    if (timer_fd_ >= 0) {
        ::close(timer_fd_);
    }
    if (epoll_fd_ >= 0) {
        ::close(epoll_fd_);
    }
    if (listen_fd_ >= 0) {
        ::close(listen_fd_);
    }
}

void Broker::start() {
    if (started_.exchange(true, std::memory_order_acq_rel)) {
        throw std::logic_error("Broker::start called more than once");
    }

    auto add_fd = [this](int fd, std::uint32_t events) {
        epoll_event event{};
        event.data.fd = fd;
        event.events = events;
        if (::epoll_ctl(epoll_fd_, EPOLL_CTL_ADD, fd, &event) < 0) {
            throw std::runtime_error("Broker: epoll_ctl(ADD) failed");
        }
    };
    add_fd(listen_fd_, EPOLLIN);
    add_fd(notifier_.fd(), EPOLLIN);
    add_fd(timer_fd_, EPOLLIN);

    const auto interval = std::chrono::duration_cast<std::chrono::nanoseconds>(
                              config_.stale_check_interval)
                              .count();
    itimerspec timer_spec{};
    timer_spec.it_value.tv_sec = interval / 1000000000LL;
    timer_spec.it_value.tv_nsec = interval % 1000000000LL;
    timer_spec.it_interval = timer_spec.it_value;
    ::timerfd_settime(timer_fd_, 0, &timer_spec, nullptr);

    running_.store(true, std::memory_order_release);
    worker_ = std::thread(&Broker::run, this);
}

void Broker::stop() {
    if (!started_.load(std::memory_order_acquire)) {
        return;
    }
    running_.store(false, std::memory_order_release);
    notifier_.notify();
}

void Broker::join() {
    if (worker_.joinable()) {
        worker_.join();
    }
}

std::uint16_t Broker::bound_port() const noexcept {
    return bound_port_;
}

BrokerStats Broker::stats() const {
    BrokerStats snapshot;
    snapshot.clients_accepted_total =
        clients_accepted_total_.load(std::memory_order_acquire);
    snapshot.clients_disconnected_total =
        clients_disconnected_total_.load(std::memory_order_acquire);
    snapshot.clients_kicked_slow_consumer =
        clients_kicked_slow_consumer_.load(std::memory_order_acquire);
    snapshot.clients_kicked_protocol_violation =
        clients_kicked_protocol_violation_.load(std::memory_order_acquire);
    snapshot.updates_dispatched =
        updates_dispatched_.load(std::memory_order_acquire);
    snapshot.updates_coalesced =
        updates_coalesced_.load(std::memory_order_acquire);
    snapshot.updates_dropped = updates_dropped_.load(std::memory_order_acquire);
    snapshot.protocol_errors = protocol_errors_.load(std::memory_order_acquire);
    return snapshot;
}

std::size_t Broker::connected_client_count() const {
    return clients_.size();
}

void Broker::run() {
    while (running_.load(std::memory_order_acquire)) {
        epoll_event events[kMaxEvents];
        const int ready =
            ::epoll_wait(epoll_fd_, events, kMaxEvents, -1);
        if (ready < 0) {
            if (errno == EINTR) {
                continue;
            }
            break;
        }

        for (int index = 0; index < ready; ++index) {
            const int fd = events[index].data.fd;
            if (fd == listen_fd_) {
                accept_client();
            } else if (fd == notifier_.fd()) {
                static_cast<void>(notifier_.drain());
                dispatch_updates();
            } else if (fd == timer_fd_) {
                std::uint64_t expirations = 0;
                ::read(timer_fd_, &expirations, sizeof(expirations));
                publish_stale_signals();
            } else {
                handle_client_event(fd, events[index].events);
            }
        }
        sweep_kicked_clients();
    }

    for (auto& [fd, client] : clients_) {
        ::epoll_ctl(epoll_fd_, EPOLL_CTL_DEL, fd, nullptr);
        ::close(fd);
    }
    clients_.clear();
}

void Broker::accept_client() {
    for (;;) {
        const int fd = ::accept4(listen_fd_, nullptr, nullptr,
                                 SOCK_NONBLOCK | SOCK_CLOEXEC);
        if (fd < 0) {
            if (errno == EAGAIN || errno == EWOULDBLOCK) {
                return;
            }
            if (errno == EINTR) {
                continue;
            }
            return;
        }

        auto client = std::make_unique<Client>();
        client->fd = fd;
        epoll_event event{};
        event.data.fd = fd;
        event.events = EPOLLIN;
        if (::epoll_ctl(epoll_fd_, EPOLL_CTL_ADD, fd, &event) < 0) {
            ::close(fd);
            continue;
        }
        clients_.emplace(fd, std::move(client));
        clients_accepted_total_.fetch_add(1, std::memory_order_acq_rel);
    }
}

void Broker::handle_client_event(int fd, std::uint32_t events) {
    const auto it = clients_.find(fd);
    if (it == clients_.end()) {
        return;
    }
    Client& client = *it->second;
    bool remove = false;

    if (events & (EPOLLERR | EPOLLHUP)) {
        remove = true;
    }

    if (!remove && (events & EPOLLIN) != 0) {
        char buffer[4096];
        for (;;) {
            const ssize_t received = ::recv(fd, buffer, sizeof(buffer), 0);
            if (received > 0) {
                client.inbound.append(buffer, static_cast<std::size_t>(received));
            } else if (received == 0) {
                remove = true;
                break;
            } else if (errno == EAGAIN || errno == EWOULDBLOCK) {
                break;
            } else if (errno != EINTR) {
                remove = true;
                break;
            }
        }

        while (!remove) {
            const auto newline = client.inbound.find('\n');
            if (newline == std::string::npos) {
                // A connection sitting on an over-long unterminated line is
                // accumulating memory without making progress; treat it as
                // a protocol violation instead of letting the buffer grow.
                if (client.inbound.size() > config_.max_command_line_bytes) {
                    clients_kicked_protocol_violation_.fetch_add(
                        1, std::memory_order_acq_rel);
                    remove = true;
                }
                break;
            }
            std::string line = client.inbound.substr(0, newline);
            client.inbound.erase(0, newline + 1);
            if (!line.empty() && line.back() == '\r') {
                line.pop_back();
            }
            handle_command(client, line);
        }
    }

    if (!remove && (events & EPOLLOUT) != 0) {
        remove = !flush_client(client);
    }

    if (remove) {
        remove_client(fd);
    }
}

void Broker::handle_command(Client& client, std::string_view line) {
    const auto space = line.find(' ');
    const std::string_view command = line.substr(0, space);
    const std::string_view argument =
        space == std::string_view::npos
            ? std::string_view{}
            : line.substr(space + 1);

    auto reply = [&client](const std::string& text) {
        client.pending += text;
    };

    if (command == "SUB" && !argument.empty()) {
        const auto name_end = argument.find(' ');
        const std::string name(argument.substr(0, name_end));

        // Optional `SINCE <seq>` tail: replay retained history before
        // going live so a reconnecting client closes its gap.
        std::uint64_t since = 0;
        bool has_since = false;
        if (name_end != std::string_view::npos) {
            constexpr std::string_view keyword = "SINCE ";
            const std::string_view tail = argument.substr(name_end + 1);
            if (tail.substr(0, keyword.size()) != keyword ||
                !parse_u64(tail.substr(keyword.size()), since)) {
                protocol_errors_.fetch_add(1, std::memory_order_acq_rel);
                reply("-ERR usage: SUB <signal> [SINCE <seq>]\n");
                update_interest(client);
                return;
            }
            has_since = true;
        }

        if (has_since) {
            bool covered = false;
            std::vector<SignalUpdate> replay =
                repository_.history_since(name, since, covered);
            if (!covered) {
                // The requested window was evicted from the bounded replay
                // buffer; replaying it would silently skip updates.
                reply("-ERR history expired for " + name + "\n");
                update_interest(client);
                return;
            }
            client.subscriptions.insert(name);
            reply("+OK\n");
            // Replay is explicit catch-up data the client asked for: it
            // must not be coalesced away, but still respects outbox
            // capacity (overflow handling inside enqueue_to_client).
            for (const SignalUpdate& update : replay) {
                enqueue_to_client(client, update, /*coalesce=*/false);
            }
            update_interest(client);
            return;
        }

        client.subscriptions.insert(name);
        reply("+OK\n");

        // Deliver the current value immediately so new subscribers do not
        // wait for the next frame.
        SignalValue current{};
        if (repository_.get(name, current)) {
            SignalUpdate update;
            update.signal_name = name;
            update.value = current;
            enqueue_to_client(client, update);
        }
    } else if (command == "UNSUB" && !argument.empty()) {
        client.subscriptions.erase(std::string(argument));
        reply("+OK\n");
    } else if (command == "PING") {
        reply("+PONG\n");
    } else if (command == "STATS") {
        // One-line operational snapshot, greppable by clients and tests.
        const BrokerStats stats = this->stats();
        char buffer[768];
        const int length = std::snprintf(
            buffer, sizeof(buffer),
            "+STATS clients=%zu accepted=%llu disconnected=%llu "
            "kicked_slow=%llu kicked_protocol=%llu dispatched=%llu "
            "coalesced=%llu dropped=%llu protocol_errors=%llu "
            "queue_depth=%zu queue_capacity=%zu "
            "queue_dropped_full=%llu queue_dropped_timeout=%llu "
            "queue_dropped_closed=%llu\n",
            clients_.size(),
            static_cast<unsigned long long>(stats.clients_accepted_total),
            static_cast<unsigned long long>(stats.clients_disconnected_total),
            static_cast<unsigned long long>(stats.clients_kicked_slow_consumer),
            static_cast<unsigned long long>(
                stats.clients_kicked_protocol_violation),
            static_cast<unsigned long long>(stats.updates_dispatched),
            static_cast<unsigned long long>(stats.updates_coalesced),
            static_cast<unsigned long long>(stats.updates_dropped),
            static_cast<unsigned long long>(stats.protocol_errors),
            update_queue_.size(),
            update_queue_.capacity(),
            static_cast<unsigned long long>(
                update_queue_.dropped_full_count()),
            static_cast<unsigned long long>(
                update_queue_.dropped_timeout_count()),
            static_cast<unsigned long long>(
                update_queue_.dropped_closed_count()));
        reply(std::string(buffer, static_cast<std::size_t>(length)));
    } else if (command == "GET" && !argument.empty()) {
        const std::string name(argument);
        SignalValue current{};
        if (repository_.get(name, current)) {
            SignalUpdate update;
            update.signal_name = name;
            update.value = current;
            reply(format_update(update, std::chrono::steady_clock::now()));
        } else {
            reply("-ERR unknown signal\n");
        }
    } else {
        protocol_errors_.fetch_add(1, std::memory_order_acq_rel);
        reply("-ERR unknown command\n");
    }

    update_interest(client);
}

void Broker::enqueue_to_client(Client& client, const SignalUpdate& update,
                               bool coalesce) {
    if (client.kicked) {
        return;  // already scheduled for removal; nothing more to queue
    }

    if (!update.is_alert && coalesce) {
        // Normal updates may be merged: replace the pending value of the
        // same signal so a slow consumer sees the latest state.
        for (auto& pending : client.outbox) {
            if (!pending.is_alert && pending.signal_name == update.signal_name) {
                pending = update;
                updates_coalesced_.fetch_add(1, std::memory_order_acq_rel);
                return;
            }
        }
    }
    client.outbox.push_back(update);

    if (client.outbox.size() > config_.client_outbox_capacity) {
        for (auto it = client.outbox.begin(); it != client.outbox.end(); ++it) {
            if (!it->is_alert) {
                client.outbox.erase(it);
                updates_dropped_.fetch_add(1, std::memory_order_acq_rel);
                return;
            }
        }
        // Outbox is full of alerts: they must not be merged or dropped,
        // so the only remaining option is to disconnect the consumer.
        client.kicked = true;
        clients_kicked_slow_consumer_.fetch_add(1, std::memory_order_acq_rel);
    }
}

bool Broker::flush_client(Client& client) {
    if (client.pending.empty()) {
        while (!client.outbox.empty()) {
            client.pending +=
                format_update(client.outbox.front(), std::chrono::steady_clock::now());
            client.outbox.pop_front();
        }
    }

    while (!client.pending.empty()) {
        const ssize_t sent =
            ::send(client.fd, client.pending.data(), client.pending.size(),
                   MSG_NOSIGNAL);
        if (sent > 0) {
            client.pending.erase(0, static_cast<std::size_t>(sent));
        } else if (sent < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
            return true;  // kernel buffer full; EPOLLOUT will resume
        } else if (sent < 0 && errno == EINTR) {
            continue;
        } else {
            return false;  // connection dead
        }
    }

    update_interest(client);
    return true;
}

void Broker::remove_client(int fd) {
    const auto it = clients_.find(fd);
    if (it == clients_.end()) {
        return;
    }
    ::epoll_ctl(epoll_fd_, EPOLL_CTL_DEL, fd, nullptr);
    ::close(fd);
    clients_.erase(it);
    clients_disconnected_total_.fetch_add(1, std::memory_order_acq_rel);
}

void Broker::update_interest(const Client& client) {
    const bool writable =
        !client.pending.empty() || !client.outbox.empty() || client.kicked;

    epoll_event event{};
    event.data.fd = client.fd;
    event.events = EPOLLIN |
                   (writable ? static_cast<std::uint32_t>(EPOLLOUT) : 0u);
    ::epoll_ctl(epoll_fd_, EPOLL_CTL_MOD, client.fd, &event);
}

void Broker::dispatch_updates() {
    SignalUpdate update;
    while (update_queue_.try_pop(update)) {
        for (auto& [fd, client] : clients_) {
            if (client->subscriptions.count(update.signal_name) != 0) {
                enqueue_to_client(*client, update);
                updates_dispatched_.fetch_add(1, std::memory_order_acq_rel);
            }
        }
    }

    // Newly queued data may sit behind an EPOLLOUT wait; make sure every
    // affected socket is registered for writing.
    for (auto& [fd, client] : clients_) {
        update_interest(*client);
    }
}

void Broker::publish_stale_signals() {
    const auto stale_updates = repository_.mark_stale_older_than(
        std::chrono::steady_clock::now(), config_.signal_stale_after);

    for (const SignalUpdate& update : stale_updates) {
        for (auto& [fd, client] : clients_) {
            if (client->subscriptions.count(update.signal_name) != 0) {
                enqueue_to_client(*client, update);
            }
        }
    }
    for (auto& [fd, client] : clients_) {
        update_interest(*client);
    }
}

void Broker::sweep_kicked_clients() {
    for (auto it = clients_.begin(); it != clients_.end();) {
        if (it->second->kicked) {
            const int fd = it->first;
            ++it;
            remove_client(fd);
        } else {
            ++it;
        }
    }
}

}  // namespace stream_gateway
