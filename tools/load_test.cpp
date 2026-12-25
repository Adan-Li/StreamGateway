// In-process load test: builds the full StreamGateway pipeline
// (log replay -> bounded queue -> decoder -> repository -> broker) and
// connects N real TCP subscriber clients on loopback.
//
// usage: load_test [clients] [frames] [outbox_capacity] [mode]
//   clients         number of TCP subscribers   (default 4)
//   frames          replayed CAN frames         (default 100000)
//   outbox_capacity per-client broker outbox cap (default 256)
//   mode            "data" (default, coalescible load_tick signal) or
//                   "alert" (alert_code frames; cannot be coalesced, so a
//                   small outbox reproduces the slow-consumer kick)
//
// Reports throughput, broker queue latency (avg/p95/max from UPD age_ms),
// slow-consumer metrics (coalesced/dropped/kicked) and per-client fairness.
// Exit code is non-zero when an invariant fails, so it can run under ctest.

#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <iostream>
#include <memory>
#include <numeric>
#include <sstream>
#include <string>
#include <thread>
#include <vector>

#include "stream_gateway/bounded_queue.h"
#include "stream_gateway/broker.h"
#include "stream_gateway/can_decoder.h"
#include "stream_gateway/can_frame.h"
#include "stream_gateway/eventfd_notifier.h"
#include "stream_gateway/log_replay_source.h"
#include "stream_gateway/signal_repository.h"

namespace {

using namespace stream_gateway;
using Clock = std::chrono::steady_clock;

constexpr const char* kSignal = "load_tick";
constexpr const char* kAlertSignal = "alert_code";

struct ClientStats {
    std::uint64_t lines{0};
    std::uint64_t bytes{0};
    bool connected{false};
    std::string error;
    std::vector<long> ages_ms;  // sampled per line; sorted at report time
};

// Connects (with retries), subscribes, then counts UPD lines and records
// the age_ms token until the broker closes the connection.
void client_worker(std::uint16_t port, const char* signal, ClientStats& stats) {
    int fd = ::socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) {
        stats.error = "socket() failed";
        return;
    }

    sockaddr_in address{};
    address.sin_family = AF_INET;
    address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    address.sin_port = htons(port);

    bool connected = false;
    for (int attempt = 0; attempt < 100 && !connected; ++attempt) {
        connected =
            ::connect(fd, reinterpret_cast<sockaddr*>(&address),
                      sizeof(address)) == 0;
        if (!connected) {
            std::this_thread::sleep_for(std::chrono::milliseconds(20));
        }
    }
    if (!connected) {
        stats.error = "connect() failed";
        ::close(fd);
        return;
    }
    stats.connected = true;

    const std::string subscribe = std::string("SUB ") + signal + "\n";
    if (::send(fd, subscribe.data(), subscribe.size(), MSG_NOSIGNAL) < 0) {
        stats.error = "SUB send failed";
        ::close(fd);
        return;
    }

    std::string buffered;
    char chunk[8192];
    for (;;) {
        const ssize_t received = ::recv(fd, chunk, sizeof(chunk), 0);
        if (received <= 0) {
            break;
        }
        stats.bytes += static_cast<std::uint64_t>(received);
        buffered.append(chunk, static_cast<std::size_t>(received));

        std::size_t newline = buffered.find('\n');
        while (newline != std::string::npos) {
            const std::string line = buffered.substr(0, newline);
            buffered.erase(0, newline + 1);
            // Tokens: UPD <name> <value> <quality> <age_ms> <seq>
            if (line.rfind("UPD ", 0) == 0) {
                ++stats.lines;
                // Tokens: UPD <name> <value> <quality> <age_ms> <seq>
                const std::size_t after_name = line.find(' ', 4);
                const std::size_t after_value =
                    after_name == std::string::npos ? after_name : line.find(' ', after_name + 1);
                const std::size_t after_quality =
                    after_value == std::string::npos ? after_value : line.find(' ', after_value + 1);
                if (after_quality != std::string::npos) {
                    const long age =
                        std::strtol(line.c_str() + after_quality + 1, nullptr, 10);
                    if (age >= 0) {
                        stats.ages_ms.push_back(age);
                    }
                }
            }
            newline = buffered.find('\n');
        }
    }
    ::close(fd);
}

}  // namespace

int main(int argc, char** argv) {
    const int client_count = argc > 1 ? std::atoi(argv[1]) : 4;
    const std::uint64_t frame_count = argc > 2 ? std::strtoull(argv[2], nullptr, 10) : 100000;
    const std::size_t outbox_capacity = argc > 3 ? std::strtoul(argv[3], nullptr, 10) : 256;

    if (client_count <= 0 || frame_count == 0) {
        std::cerr << "invalid arguments\n";
        return 1;
    }

    const bool alert_mode = argc > 4 && std::string(argv[4]) == "alert";
    const char* signal = alert_mode ? kAlertSignal : kSignal;

    SignalDatabase database = make_default_signal_database();
    if (!alert_mode) {
        // One dedicated load signal per frame; keeps decoding cheap.
        database.add(SignalSpec{0x300, 0, 2, kSignal, 1.0, 0.0, 0.0, 65535.0,
                                false});
    }

    std::ostringstream log;
    log << "# load test\n";
    for (std::uint64_t index = 0; index < frame_count; ++index) {
        const unsigned value = static_cast<unsigned>(index) & 0xFFFFu;
        char line[64];
        if (alert_mode) {
            // Frame 0x200 carries alert_code (is_alert=true in the default
            // database): never coalesced, so a small outbox kicks clients.
            std::snprintf(line, sizeof(line), "(1000.%06llu) vcan0 200#%02X\n",
                          static_cast<unsigned long long>(index % 1000000),
                          value & 0xFFu);
        } else {
            std::snprintf(line, sizeof(line), "(1000.%06llu) vcan0 300#%02X%02X\n",
                          static_cast<unsigned long long>(index % 1000000),
                          value & 0xFFu, (value >> 8) & 0xFFu);
        }
        log << line;
    }

    BoundedQueue<CanFrame> frame_queue(1024);
    BoundedQueue<SignalUpdate> update_queue(4096);
    SignalRepository repository;
    EventFdNotifier notifier;

    BrokerConfig config;
    config.client_outbox_capacity = outbox_capacity;
    Broker broker(0, config, repository, update_queue, notifier);

    LogReplaySource source(std::make_unique<std::istringstream>(log.str()),
                           frame_queue);

    broker.start();
    source.start();
    const std::uint16_t port = broker.bound_port();

    std::cout << "== StreamGateway load test ==\n"
              << "clients: " << client_count << ", frames: " << frame_count
              << ", outbox capacity: " << outbox_capacity
              << ", signal: " << signal << " (" << (alert_mode ? "alert" : "data")
              << "), port: " << port << '\n';

    std::vector<ClientStats> client_stats(static_cast<std::size_t>(client_count));
    std::vector<std::thread> clients;
    clients.reserve(client_stats.size());
    for (int index = 0; index < client_count; ++index) {
        clients.emplace_back(client_worker, port, signal,
                             std::ref(client_stats[static_cast<std::size_t>(index)]));
    }

    std::thread decoder([&] {
        CanFrame frame{};
        while (frame_queue.pop(frame)) {
            for (SignalUpdate update : decode_frame(frame, database)) {
                update.value = repository.apply(update);
                update_queue.push(update);
            }
            notifier.notify();
        }
        update_queue.close();
    });

    const auto begin = Clock::now();
    source.join();
    decoder.join();
    while (!(update_queue.closed() && update_queue.size() == 0)) {
        notifier.notify();
        std::this_thread::sleep_for(std::chrono::milliseconds(2));
    }
    broker.stop();
    broker.join();
    const auto end = Clock::now();

    for (auto& client : clients) {
        client.join();
    }

    const double elapsed_s =
        std::chrono::duration<double>(end - begin).count();
    const BrokerStats stats = broker.stats();

    std::uint64_t total_lines = 0;
    double total_age = 0.0;
    std::size_t age_samples = 0;
    long max_age = 0;
    std::vector<long> all_ages;
    for (const auto& client : client_stats) {
        total_lines += client.lines;
        all_ages.insert(all_ages.end(), client.ages_ms.begin(),
                        client.ages_ms.end());
    }
    std::sort(all_ages.begin(), all_ages.end());
    if (!all_ages.empty()) {
        total_age = std::accumulate(all_ages.begin(), all_ages.end(), 0.0);
        age_samples = all_ages.size();
        max_age = all_ages.back();
    }

    std::cout << "pipeline  : " << frame_count << " frames in " << elapsed_s
              << " s (" << static_cast<double>(frame_count) / elapsed_s
              << " frames/s)\n"
              << "source    : pushed=" << source.frames_pushed()
              << " skipped_lines=" << source.skipped_line_count() << '\n'
              << "broker    : dispatched=" << stats.updates_dispatched
              << " coalesced=" << stats.updates_coalesced
              << " dropped=" << stats.updates_dropped
              << " kicked=" << stats.clients_kicked_slow_consumer << '\n'
              << "clients   : received=" << total_lines << " UPD ("
              << (elapsed_s > 0.0 ? static_cast<double>(total_lines) / elapsed_s : 0.0)
              << " UPD/s)\n";
    if (age_samples > 0) {
        const double avg = total_age / static_cast<double>(age_samples);
        const long p95 = all_ages[static_cast<std::size_t>(
            0.95 * static_cast<double>(all_ages.size() - 1))];
        std::cout << "latency   : broker queue age_ms avg=" << avg
                  << " p95=" << p95 << " max=" << max_age << '\n';
    }
    for (std::size_t index = 0; index < client_stats.size(); ++index) {
        const auto& client = client_stats[index];
        std::cout << "  client[" << index << "]: " << client.lines << " lines, "
                  << client.bytes << " bytes"
                  << (client.connected ? "" : " (" + client.error + ")")
                  << '\n';
    }

    bool ok = true;
    for (std::size_t index = 0; index < client_stats.size(); ++index) {
        if (!client_stats[index].connected) {
            std::cerr << "invariant failed: client[" << index
                      << "] did not connect\n";
            ok = false;
        }
        // In alert mode with a small outbox, clients are kicked before
        // receiving anything; that is the scenario under test, not a failure.
        if (!alert_mode && client_stats[index].lines == 0) {
            std::cerr << "invariant failed: client[" << index
                      << "] received nothing\n";
            ok = false;
        }
    }
    if (source.frames_pushed() != frame_count) {
        std::cerr << "invariant failed: source pushed "
                  << source.frames_pushed() << " of " << frame_count << '\n';
        ok = false;
    }
    std::cout << (ok ? "OK\n" : "FAILED\n");
    return ok ? 0 : 1;
}
