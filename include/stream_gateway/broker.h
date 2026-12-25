#pragma once

#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <memory>
#include <string>
#include <string_view>
#include <thread>
#include <unordered_map>
#include <unordered_set>

#include "stream_gateway/bounded_queue.h"
#include "stream_gateway/eventfd_notifier.h"
#include "stream_gateway/signal.h"
#include "stream_gateway/signal_repository.h"

namespace stream_gateway {

struct BrokerConfig {
    // Per-client pending update limit. Normal updates overflow by
    // coalescing (replace the pending value of the same signal);
    // alert overflow kicks the client.
    std::size_t client_outbox_capacity{256};
    // How often the broker checks for stale signals.
    std::chrono::milliseconds stale_check_interval{1000};
    // A good signal with no update for this long transitions to stale.
    std::chrono::milliseconds signal_stale_after{5000};
    // Upper bound for a single unparsed client command. A connection
    // buffering more bytes than this without a terminating '\n' is
    // closed as a protocol violation (slow-DoS protection).
    std::size_t max_command_line_bytes{4096};
};

struct BrokerStats {
    std::uint64_t clients_accepted_total{0};
    std::uint64_t clients_disconnected_total{0};
    std::uint64_t clients_kicked_slow_consumer{0};
    std::uint64_t clients_kicked_protocol_violation{0};
    std::uint64_t updates_dispatched{0};
    std::uint64_t updates_coalesced{0};
    std::uint64_t updates_dropped{0};
    std::uint64_t protocol_errors{0};
};

// TCP publish/subscribe broker running on its own epoll thread.
//
// Wire protocol (one line per command, '\n' terminated):
//   client -> broker:  SUB <signal> [SINCE <seq>] | UNSUB <signal>
//                      | GET <signal> | PING | STATS
//   broker -> client:  +OK | +PONG | -ERR <reason>
//                      UPD <signal> <value> <quality> <age_ms> <seq>
//                      +STATS <key=value ...>
//
// SINCE replays retained history with sequence > <seq> before live
// updates, so a reconnecting client can close the gap it missed while
// disconnected. When the requested sequence fell outside the retained
// history the broker answers `-ERR history expired for <signal>` and the
// client must resynchronise (plain SUB).
//
// Update path: decoder pushes SignalUpdate into update_queue and calls
// notify() on the EventFdNotifier; the epoll loop wakes on the eventfd,
// drains the queue and fans the updates out to subscribed clients.
//
// Slow-consumer policy: per-client outbox capped at client_outbox_capacity.
// Normal updates are coalesced (same signal replaces pending value,
// counted in updates_coalesced). When the outbox is full of alerts,
// the client is disconnected (counted in clients_kicked_slow_consumer).
class Broker {
public:
    Broker(std::uint16_t port, const BrokerConfig& config,
           SignalRepository& repository,
           BoundedQueue<SignalUpdate>& update_queue,
           EventFdNotifier& notifier);
    ~Broker();

    Broker(const Broker&) = delete;
    Broker& operator=(const Broker&) = delete;

    void start();
    // Thread-safe: wakes the epoll loop and joins the worker.
    void stop();
    void join();

    [[nodiscard]] std::uint16_t bound_port() const noexcept;
    [[nodiscard]] BrokerStats stats() const;
    [[nodiscard]] std::size_t connected_client_count() const;

private:
    struct Client {
        int fd{-1};
        std::unordered_set<std::string> subscriptions;
        std::deque<SignalUpdate> outbox;
        std::string pending;  // serialized bytes waiting for the socket
        std::string inbound;  // unparsed bytes received from the client
        bool kicked{false};
    };

    void run();
    void accept_client();
    void handle_client_event(int fd, std::uint32_t events);
    void handle_command(Client& client, std::string_view line);
    void enqueue_to_client(Client& client, const SignalUpdate& update,
                           bool coalesce = true);
    bool flush_client(Client& client);
    void remove_client(int fd);
    void update_interest(const Client& client);
    void dispatch_updates();
    void publish_stale_signals();
    void sweep_kicked_clients();

    SignalRepository& repository_;
    BoundedQueue<SignalUpdate>& update_queue_;
    EventFdNotifier& notifier_;
    BrokerConfig config_;

    int listen_fd_{-1};
    int epoll_fd_{-1};
    int timer_fd_{-1};
    std::uint16_t bound_port_{0};

    std::unordered_map<int, std::unique_ptr<Client>> clients_;
    std::thread worker_;
    std::atomic<bool> started_{false};
    std::atomic<bool> running_{false};

    std::atomic<std::uint64_t> clients_accepted_total_{0};
    std::atomic<std::uint64_t> clients_disconnected_total_{0};
    std::atomic<std::uint64_t> clients_kicked_slow_consumer_{0};
    std::atomic<std::uint64_t> clients_kicked_protocol_violation_{0};
    std::atomic<std::uint64_t> updates_dispatched_{0};
    std::atomic<std::uint64_t> updates_coalesced_{0};
    std::atomic<std::uint64_t> updates_dropped_{0};
    std::atomic<std::uint64_t> protocol_errors_{0};
};

}  // namespace stream_gateway
