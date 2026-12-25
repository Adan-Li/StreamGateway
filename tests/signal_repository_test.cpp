#include <chrono>
#include <thread>

#include <gtest/gtest.h>

#include "stream_gateway/signal.h"
#include "stream_gateway/signal_repository.h"

namespace {

using stream_gateway::SignalQuality;
using stream_gateway::SignalRepository;
using stream_gateway::SignalUpdate;
using stream_gateway::SignalValue;

SignalUpdate make_update(const std::string& name, double value,
                         SignalQuality quality = SignalQuality::good) {
    SignalUpdate update;
    update.signal_name = name;
    update.value.value = value;
    update.value.quality = quality;
    update.value.updated_at = std::chrono::steady_clock::now();
    return update;
}

TEST(SignalRepositoryTest, ApplyThenGetReturnsLatestValue) {
    SignalRepository repository;

    repository.apply(make_update("speed", 10.0));
    repository.apply(make_update("speed", 20.0));

    SignalValue value{};
    ASSERT_TRUE(repository.get("speed", value));
    EXPECT_DOUBLE_EQ(value.value, 20.0);
    EXPECT_EQ(value.sequence, 2u);
}

TEST(SignalRepositoryTest, ApplyReturnsValueWithNewSequenceForDispatch) {
    SignalRepository repository;

    SignalUpdate update = make_update("speed", 88.5);
    const SignalValue applied = repository.apply(update);

    // This mirrors the decoder path: replace the decoded value with the
    // repository snapshot before queueing the update for the broker.
    update.value = applied;

    EXPECT_DOUBLE_EQ(update.value.value, 88.5);
    EXPECT_EQ(update.value.quality, SignalQuality::good);
    EXPECT_EQ(update.value.sequence, 1u);

    const SignalValue second = repository.apply(make_update("speed", 89.0));
    EXPECT_EQ(second.sequence, 2u);
}

TEST(SignalRepositoryTest, GetUnknownSignalReturnsFalse) {
    SignalRepository repository;
    SignalValue value{};
    EXPECT_FALSE(repository.get("missing", value));
}

TEST(SignalRepositoryTest, SnapshotContainsAllSignalsOrderedByName) {
    SignalRepository repository;
    repository.apply(make_update("battery", 80.0));
    repository.apply(make_update("speed", 42.0));

    const auto snapshot = repository.snapshot();
    ASSERT_EQ(snapshot.size(), 2u);
    EXPECT_EQ(snapshot[0].first, "battery");
    EXPECT_EQ(snapshot[1].first, "speed");
}

TEST(SignalRepositoryTest, MarkStaleTransitionsOnlyGoodSignalsOnce) {
    SignalRepository repository;
    repository.apply(make_update("fresh", 1.0));
    repository.apply(make_update("bad", 2.0, SignalQuality::invalid));
    repository.apply(make_update("already_stale", 3.0, SignalQuality::stale));

    // Sleep so even "fresh" is older than the 0-age threshold... actually use
    // a zero age so everything qualifies immediately.
    const auto transitions = repository.mark_stale_older_than(
        std::chrono::steady_clock::now(),
        std::chrono::steady_clock::duration::zero());

    ASSERT_EQ(transitions.size(), 1u);
    EXPECT_EQ(transitions[0].signal_name, "fresh");
    EXPECT_EQ(transitions[0].value.quality, SignalQuality::stale);

    // Second sweep: nothing new transitions.
    EXPECT_TRUE(repository.mark_stale_older_than(
                    std::chrono::steady_clock::now(),
                    std::chrono::steady_clock::duration::zero())
                    .empty());

    SignalValue value{};
    ASSERT_TRUE(repository.get("bad", value));
    EXPECT_EQ(value.quality, SignalQuality::invalid);
}

TEST(SignalRepositoryTest, DoesNotMarkRecentlyUpdatedSignalStale) {
    SignalRepository repository;
    repository.apply(make_update("live", 1.0));

    const auto transitions = repository.mark_stale_older_than(
        std::chrono::steady_clock::now(), std::chrono::seconds(60));

    EXPECT_TRUE(transitions.empty());
}

TEST(SignalRepositoryTest, HistorySinceReplaysUpdatesAfterSequence) {
    SignalRepository repository;
    for (int index = 1; index <= 3; ++index) {
        repository.apply(make_update("speed", static_cast<double>(index)));
    }

    bool covered = false;
    const auto replay = repository.history_since("speed", 1, covered);

    ASSERT_TRUE(covered);
    ASSERT_EQ(replay.size(), 2u);
    EXPECT_EQ(replay[0].value.sequence, 2u);
    EXPECT_EQ(replay[1].value.sequence, 3u);
    EXPECT_DOUBLE_EQ(replay[0].value.value, 2.0);
}

TEST(SignalRepositoryTest, HistorySinceCoveredWhenSinceIsNewest) {
    SignalRepository repository;
    repository.apply(make_update("speed", 1.0));

    bool covered = false;
    const auto replay =
        repository.history_since("speed", /*since=*/1, covered);

    EXPECT_TRUE(covered);
    EXPECT_TRUE(replay.empty());
}

TEST(SignalRepositoryTest, HistorySinceReportsGapAfterEviction) {
    SignalRepository repository(/*history_per_signal=*/4);
    for (int index = 1; index <= 6; ++index) {
        repository.apply(make_update("speed", static_cast<double>(index)));
    }

    // seq 1 and 2 were evicted; asking from there must report the gap.
    bool covered = true;
    EXPECT_TRUE(repository.history_since("speed", 1, covered).empty());
    EXPECT_FALSE(covered);

    // seq 3 is the oldest retained entry; asking from 2 is still served.
    const auto replay = repository.history_since("speed", 2, covered);
    ASSERT_TRUE(covered);
    ASSERT_EQ(replay.size(), 4u);
    EXPECT_EQ(replay.front().value.sequence, 3u);
    EXPECT_EQ(replay.back().value.sequence, 6u);
}

TEST(SignalRepositoryTest, HistorySinceUnknownSignalIsNotCovered) {
    SignalRepository repository;
    bool covered = true;
    EXPECT_TRUE(repository.history_since("missing", 0, covered).empty());
    EXPECT_FALSE(covered);
}

TEST(SignalRepositoryTest, HistoryDisabledServesNothing) {
    SignalRepository repository(/*history_per_signal=*/0);
    repository.apply(make_update("speed", 1.0));

    bool covered = true;
    EXPECT_TRUE(repository.history_since("speed", 0, covered).empty());
    EXPECT_FALSE(covered);
}

}  // namespace
