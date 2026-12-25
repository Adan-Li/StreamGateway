#include <chrono>
#include <csignal>
#include <cstdint>
#include <iostream>
#include <memory>
#include <string>
#include <thread>

#include "stream_gateway/bounded_queue.h"
#include "stream_gateway/broker.h"
#include "stream_gateway/can_decoder.h"
#include "stream_gateway/can_frame.h"
#include "stream_gateway/can_source.h"
#include "stream_gateway/eventfd_notifier.h"
#include "stream_gateway/log_replay_source.h"
#include "stream_gateway/signal_repository.h"
#include "stream_gateway/socket_can_source.h"

namespace {

// Set by the SIGINT/SIGTERM handler; polled by the monitor thread.
volatile std::sig_atomic_t g_shutdown_requested = 0;

void handle_shutdown_signal(int) {
    g_shutdown_requested = 1;
}

struct Options {
    std::string input;
    bool is_can{false};
    std::uint16_t port{0};
    double speed{0.0};
};

int run(const Options& options) {
    using namespace stream_gateway;

    SignalDatabase database = make_default_signal_database();
    SignalRepository repository;
    BoundedQueue<CanFrame> frame_queue(256);
    BoundedQueue<SignalUpdate> update_queue(1024);
    EventFdNotifier notifier;
    BrokerConfig broker_config;
    Broker broker(options.port, broker_config, repository, update_queue,
                  notifier);

    std::unique_ptr<CanSource> source;
    if (options.is_can) {
        source = std::make_unique<SocketCanSource>(options.input, frame_queue);
    } else {
        source = std::make_unique<LogReplaySource>(options.input, frame_queue,
                                                   ReplayPacing{options.speed});
    }

    broker.start();
    source->start();

    std::cout << "StreamGateway listening on 127.0.0.1:" << broker.bound_port()
              << " - try: nc 127.0.0.1 " << broker.bound_port() << '\n';
    if (options.is_can) {
        std::cout << "Live input from SocketCAN interface: " << options.input
                  << '\n';
    } else {
        std::cout << "Replaying log: " << options.input;
        if (options.speed > 0.0) {
            std::cout << " at " << options.speed << "x";
        } else {
            std::cout << " (full speed)";
        }
        std::cout << '\n';
    }

    // Single decoder thread: keeps update ordering, owns the repository
    // writes and the update queue production.
    std::thread decoder([&] {
        CanFrame frame{};
        while (frame_queue.pop(frame)) {
            for (SignalUpdate update : decode_frame(frame, database)) {
                // Forward the repository-assigned sequence so live UPD
                // messages carry the same monotonic counter as GET/SUB.
                update.value = repository.apply(update);
                update_queue.push(update);
            }
            notifier.notify();  // one wake-up per batch of decoded frames
        }
        update_queue.close();
    });

    // Watches for Ctrl+C and propagates it as a source stop, so that both
    // live CAN mode (no EOF) and a long paced replay shut down cleanly.
    std::thread monitor([&] {
        while (g_shutdown_requested == 0 && source->running()) {
            std::this_thread::sleep_for(std::chrono::milliseconds(100));
        }
        source->request_stop();
    });

    source->join();
    decoder.join();
    monitor.join();

    // Let the broker drain everything produced before shutting it down.
    while (!(update_queue.closed() && update_queue.size() == 0)) {
        notifier.notify();
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }

    broker.stop();
    broker.join();

    const BrokerStats stats = broker.stats();
    std::cout << "Shutdown complete.\n"
              << "  clients accepted : " << stats.clients_accepted_total << '\n'
              << "  updates dispatched: " << stats.updates_dispatched << '\n'
              << "  coalesced        : " << stats.updates_coalesced << '\n'
              << "  dropped          : " << stats.updates_dropped << '\n'
              << "  kicked (slow)    : " << stats.clients_kicked_slow_consumer
              << '\n';
    return 0;
}

void print_usage() {
    std::cerr << "usage:\n"
              << "  stream_gateway <replay.log> [port] [speed]\n"
              << "  stream_gateway --can <interface> [port]\n"
              << "  speed: replay multiplier; 0 (default) = full speed, "
                 "1 = real time, 2 = 2x fast forward\n";
}

}  // namespace

int main(int argc, char** argv) {
    if (argc < 2) {
        print_usage();
        return 1;
    }

    Options options;
    int arg_index = 1;
    if (std::string(argv[1]) == "--can") {
        if (argc < 3) {
            print_usage();
            return 1;
        }
        options.is_can = true;
        options.input = argv[2];
        arg_index = 3;
    } else {
        options.input = argv[1];
        arg_index = 2;
    }

    if (argc > arg_index) {
        try {
            options.port = static_cast<std::uint16_t>(
                std::stoul(argv[arg_index]));
        } catch (...) {
            std::cerr << "invalid port: " << argv[arg_index] << '\n';
            return 1;
        }
    }

    if (!options.is_can && argc > arg_index + 1) {
        try {
            options.speed = std::stod(argv[arg_index + 1]);
            if (options.speed < 0.0) {
                throw std::out_of_range("negative");
            }
        } catch (...) {
            std::cerr << "invalid speed multiplier: " << argv[arg_index + 1]
                      << '\n';
            return 1;
        }
    }

    std::signal(SIGINT, handle_shutdown_signal);
    std::signal(SIGTERM, handle_shutdown_signal);

    try {
        return run(options);
    } catch (const std::exception& error) {
        std::cerr << "fatal: " << error.what() << '\n';
        return 1;
    }
}
