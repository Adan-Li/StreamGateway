#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

#include <chrono>
#include <cstdint>
#include <string>
#include <thread>
#include <vector>

#include <gtest/gtest.h>

#include "stream_gateway/bounded_queue.h"
#include "stream_gateway/broker.h"
#include "stream_gateway/eventfd_notifier.h"
#include "stream_gateway/signal.h"
#include "stream_gateway/signal_repository.h"

namespace {

using stream_gateway::BoundedQueue;
using stream_gateway::Broker;
using stream_gateway::BrokerConfig;
using stream_gateway::EventFdNotifier;
using stream_gateway::SignalQuality;
using stream_gateway::SignalRepository;
using stream_gateway::SignalUpdate;
using stream_gateway::SignalValue;

// Blocking test client with 2-second socket timeouts; RecvLine returns
// false both on timeout/error and on orderly connection shutdown.
class TcpTestClient {
public:
    ~TcpTestClient() {
        if (fd_ >= 0) {
            ::close(fd_);
        }
    }

    bool Connect(std::uint16_t port) {
        fd_ = ::socket(AF_INET, SOCK_STREAM, 0);
        if (fd_ < 0) {
            return false;
        }

        timeval timeout{2, 0};
        ::setsockopt(fd_, SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof(timeout));

        sockaddr_in address{};
        address.sin_family = AF_INET;
        address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
        address.sin_port = htons(port);
        return ::connect(fd_, reinterpret_cast<sockaddr*>(&address),
                         sizeof(address)) == 0;
    }

    bool Send(const std::string& text) {
        return ::send(fd_, text.data(), text.size(), 0) ==
               static_cast<ssize_t>(text.size());
    }

    bool RecvLine(std::string& out) {
        for (;;) {
            const auto newline = buffered_.find('\n');
            if (newline != std::string::npos) {
                out = buffered_.substr(0, newline);
                buffered_.erase(0, newline + 1);
                return true;
            }
            char chunk[256];
            const ssize_t received = ::recv(fd_, chunk, sizeof(chunk), 0);
            if (received <= 0) {
                return false;
            }
            buffered_.append(chunk, static_cast<std::size_t>(received));
        }
    }

    // Used to observe orderly shutdown (recv returns 0).
    bool WaitForClose() {
        char chunk[16];
        return ::recv(fd_, chunk, sizeof(chunk), 0) == 0;
    }

private:
    int fd_{-1};
    std::string buffered_;
};

SignalUpdate make_update(const std::string& name, double value,
                         bool is_alert = false) {
    SignalUpdate update;
    update.signal_name = name;
    update.is_alert = is_alert;
    update.value.value = value;
    update.value.quality = SignalQuality::good;
    update.value.updated_at = std::chrono::steady_clock::now();
    update.value.sequence = 1;
    return update;
}

class BrokerTest : public ::testing::Test {
protected:
    // Creates and starts the broker with the current config_. Tests that
    // need a custom configuration set config_ fields before calling this.
    void StartBroker() {
        broker_ = std::make_unique<Broker>(0, config_, repository_, updates_,
                                           notifier_);
        broker_->start();
        port_ = broker_->bound_port();
    }

    void TearDown() override {
        if (broker_) {
            broker_->stop();
            broker_->join();
        }
    }

    // Mirrors the real pipeline: the decoder applies every update to the
    // repository before queueing it for the broker, and forwards the
    // repository-assigned sequence with the queued update.
    void PushAndNotify(const SignalUpdate& update) {
        SignalUpdate applied = update;
        applied.value = repository_.apply(update);
        ASSERT_TRUE(updates_.push(applied));
        notifier_.notify();
    }

    BrokerConfig config_;
    SignalRepository repository_;
    BoundedQueue<SignalUpdate> updates_{64};
    EventFdNotifier notifier_;
    std::unique_ptr<Broker> broker_;
    std::uint16_t port_{0};
};

TEST_F(BrokerTest, DeliversUpdatesToSubscribedClients) {
    StartBroker();
    TcpTestClient first;
    TcpTestClient second;
    ASSERT_TRUE(first.Connect(port_));
    ASSERT_TRUE(second.Connect(port_));
    ASSERT_TRUE(first.Send("SUB speed\n"));
    ASSERT_TRUE(second.Send("SUB speed\n"));

    std::string line;
    ASSERT_TRUE(first.RecvLine(line));
    EXPECT_EQ(line, "+OK");
    ASSERT_TRUE(second.RecvLine(line));
    EXPECT_EQ(line, "+OK");

    PushAndNotify(make_update("speed", 88.5));

    // Compare the first four tokens only; age and sequence are timing-
    // dependent and asserted elsewhere.
    ASSERT_TRUE(first.RecvLine(line));
    EXPECT_EQ(line, "UPD speed 88.5 good 0 1");
    ASSERT_TRUE(second.RecvLine(line));
    EXPECT_EQ(line, "UPD speed 88.5 good 0 1");
}

TEST_F(BrokerTest, UnsubscribedClientReceivesNothing) {
    StartBroker();
    TcpTestClient client;
    ASSERT_TRUE(client.Connect(port_));

    PushAndNotify(make_update("speed", 10.0));

    std::string line;
    EXPECT_FALSE(client.RecvLine(line));
    EXPECT_EQ(broker_->stats().updates_dispatched, 0u);
}

TEST_F(BrokerTest, CoalescesPendingNormalUpdatesForSlowConsumer) {
    config_.client_outbox_capacity = 4;
    StartBroker();
    TcpTestClient client;
    ASSERT_TRUE(client.Connect(port_));
    ASSERT_TRUE(client.Send("SUB speed\n"));

    std::string line;
    ASSERT_TRUE(client.RecvLine(line));  // +OK

    for (int index = 0; index < 20; ++index) {
        PushAndNotify(make_update("speed", static_cast<double>(index)));
    }

    // The last value must survive coalescing and eventually arrive
    // (value 19 from the 20th push, repository sequence 20).
    bool received_last = false;
    for (int attempt = 0; attempt < 10 && !received_last; ++attempt) {
        if (client.RecvLine(line)) {
            received_last = line == "UPD speed 19 good 0 20";
        }
    }
    EXPECT_TRUE(received_last);
    EXPECT_GE(broker_->stats().updates_coalesced, 1u);
}

TEST_F(BrokerTest, KicksSlowConsumerWhenOutboxFullOfAlerts) {
    config_.client_outbox_capacity = 4;
    StartBroker();
    TcpTestClient client;
    ASSERT_TRUE(client.Connect(port_));
    ASSERT_TRUE(client.Send("SUB alert_code\n"));

    std::string line;
    ASSERT_TRUE(client.RecvLine(line));  // +OK

    for (int index = 0; index < 20; ++index) {
        PushAndNotify(make_update("alert_code", index, /*is_alert=*/true));
    }

    EXPECT_TRUE(client.WaitForClose());
    EXPECT_EQ(broker_->stats().clients_kicked_slow_consumer, 1u);
}

TEST_F(BrokerTest, PublishesStaleTransitionsToSubscribers) {
    config_.stale_check_interval = std::chrono::milliseconds(20);
    config_.signal_stale_after = std::chrono::milliseconds(10);
    StartBroker();
    TcpTestClient client;
    ASSERT_TRUE(client.Connect(port_));
    ASSERT_TRUE(client.Send("SUB speed\n"));

    std::string line;
    ASSERT_TRUE(client.RecvLine(line));  // +OK

    PushAndNotify(make_update("speed", 10.0));
    ASSERT_TRUE(client.RecvLine(line));
    EXPECT_EQ(line, "UPD speed 10 good 0 1");

    // After the stale interval the broker must republish with quality stale.
    bool saw_stale = false;
    for (int attempt = 0; attempt < 20 && !saw_stale; ++attempt) {
        if (client.RecvLine(line) && line.find("stale") != std::string::npos) {
            saw_stale = true;
        }
    }
    EXPECT_TRUE(saw_stale);
}

TEST_F(BrokerTest, HandlesPingGetAndUnknownCommands) {
    StartBroker();
    TcpTestClient client;
    ASSERT_TRUE(client.Connect(port_));

    ASSERT_TRUE(client.Send("PING\n"));
    std::string line;
    ASSERT_TRUE(client.RecvLine(line));
    EXPECT_EQ(line, "+PONG");

    ASSERT_TRUE(client.Send("GET missing\n"));
    ASSERT_TRUE(client.RecvLine(line));
    EXPECT_EQ(line, "-ERR unknown signal");

    ASSERT_TRUE(client.Send("BOGUS\n"));
    ASSERT_TRUE(client.RecvLine(line));
    EXPECT_EQ(line, "-ERR unknown command");
    EXPECT_EQ(broker_->stats().protocol_errors, 1u);
}

TEST_F(BrokerTest, SubDeliversCurrentRepositoryValueImmediately) {
    repository_.apply(make_update("speed", 55.5));
    StartBroker();

    TcpTestClient client;
    ASSERT_TRUE(client.Connect(port_));
    ASSERT_TRUE(client.Send("SUB speed\n"));

    std::string line;
    ASSERT_TRUE(client.RecvLine(line));
    EXPECT_EQ(line, "+OK");
    ASSERT_TRUE(client.RecvLine(line));
    // The age token is millisecond-resolution and timing-dependent;
    // check value/quality tokens and the repository sequence suffix.
    ASSERT_GE(line.size(), 22u) << "line was: " << line;
    EXPECT_EQ(line.substr(0, 20), "UPD speed 55.5 good ");
    EXPECT_EQ(line.substr(line.size() - 2), " 1") << "line was: " << line;
}

// Splits "UPD <name> <value> <quality> <age_ms> <seq>" into tokens so
// tests can ignore the timing-dependent age field.
std::vector<std::string> SplitTokens(const std::string& line) {
    std::vector<std::string> tokens;
    std::string current;
    for (char ch : line) {
        if (ch == ' ') {
            tokens.push_back(current);
            current.clear();
        } else {
            current += ch;
        }
    }
    tokens.push_back(current);
    return tokens;
}

TEST_F(BrokerTest, SubSinceReplaysMissedUpdatesThenGoesLive) {
    StartBroker();

    // Three updates while nobody is subscribed (sequences 1..3).
    for (int index = 1; index <= 3; ++index) {
        PushAndNotify(make_update("speed", static_cast<double>(index)));
    }

    TcpTestClient client;
    ASSERT_TRUE(client.Connect(port_));
    ASSERT_TRUE(client.Send("SUB speed SINCE 1\n"));

    std::string line;
    ASSERT_TRUE(client.RecvLine(line));
    EXPECT_EQ(line, "+OK");

    // The gap (sequences 2 and 3) is replayed oldest-first...
    for (int expected_seq = 2; expected_seq <= 3; ++expected_seq) {
        ASSERT_TRUE(client.RecvLine(line));
        const auto tokens = SplitTokens(line);
        ASSERT_EQ(tokens.size(), 6u) << "line was: " << line;
        EXPECT_EQ(tokens[0], "UPD");
        EXPECT_EQ(tokens[1], "speed");
        EXPECT_EQ(tokens[2], std::to_string(expected_seq));
        EXPECT_EQ(tokens[3], "good");
        EXPECT_EQ(tokens[5], std::to_string(expected_seq));
    }

    // ...and live updates continue from there without duplicates.
    PushAndNotify(make_update("speed", 4.0));
    ASSERT_TRUE(client.RecvLine(line));
    const auto tokens = SplitTokens(line);
    ASSERT_EQ(tokens.size(), 6u) << "line was: " << line;
    EXPECT_EQ(tokens[2], "4");
    EXPECT_EQ(tokens[5], "4");
}

TEST_F(BrokerTest, SubSinceRejectsWindowEvictedFromReplayBuffer) {
    StartBroker();

    // Default repository history retains 64 entries; push 70 so the
    // earliest sequences are evicted.
    for (int index = 1; index <= 70; ++index) {
        PushAndNotify(make_update("speed", static_cast<double>(index)));
    }

    TcpTestClient client;
    ASSERT_TRUE(client.Connect(port_));
    ASSERT_TRUE(client.Send("SUB speed SINCE 1\n"));

    std::string line;
    ASSERT_TRUE(client.RecvLine(line));
    EXPECT_EQ(line, "-ERR history expired for speed");

    // The client was not subscribed; the same updates replay fine from a
    // covered sequence (oldest retained is 7).
    ASSERT_TRUE(client.Send("SUB speed SINCE 69\n"));
    ASSERT_TRUE(client.RecvLine(line));
    EXPECT_EQ(line, "+OK");
    ASSERT_TRUE(client.RecvLine(line));
    const auto tokens = SplitTokens(line);
    ASSERT_EQ(tokens.size(), 6u) << "line was: " << line;
    EXPECT_EQ(tokens[2], "70");
    EXPECT_EQ(tokens[5], "70");
}

TEST_F(BrokerTest, SubSinceRejectsMalformedSequence) {
    StartBroker();
    TcpTestClient client;
    ASSERT_TRUE(client.Connect(port_));
    ASSERT_TRUE(client.Send("SUB speed SINCE abc\n"));

    std::string line;
    ASSERT_TRUE(client.RecvLine(line));
    EXPECT_EQ(line, "-ERR usage: SUB <signal> [SINCE <seq>]");
    EXPECT_EQ(broker_->stats().protocol_errors, 1u);
}

TEST_F(BrokerTest, KicksClientThatBuffersOverlongCommandLine) {
    config_.max_command_line_bytes = 64;
    StartBroker();
    TcpTestClient client;
    ASSERT_TRUE(client.Connect(port_));

    // No '\n': the broker must close the connection instead of letting
    // the unparsed buffer grow without bound.
    ASSERT_TRUE(client.Send(std::string(4096, 'X')));

    EXPECT_TRUE(client.WaitForClose());
    EXPECT_EQ(broker_->stats().clients_kicked_protocol_violation, 1u);
}

TEST_F(BrokerTest, StatsReportsBrokerAndQueueCounters) {
    StartBroker();
    TcpTestClient client;
    ASSERT_TRUE(client.Connect(port_));
    ASSERT_TRUE(client.Send("SUB speed\n"));

    std::string line;
    ASSERT_TRUE(client.RecvLine(line));  // +OK

    PushAndNotify(make_update("speed", 1.0));
    ASSERT_TRUE(client.RecvLine(line));  // UPD

    ASSERT_TRUE(client.Send("STATS\n"));
    ASSERT_TRUE(client.RecvLine(line));
    EXPECT_EQ(line.substr(0, 7), "+STATS ");
    EXPECT_NE(line.find("clients=1 "), std::string::npos) << line;
    EXPECT_NE(line.find("dispatched=1 "), std::string::npos) << line;
    EXPECT_NE(line.find("queue_capacity=64 "), std::string::npos) << line;
}

}  // namespace
