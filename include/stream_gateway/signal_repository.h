#pragma once

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <map>
#include <mutex>
#include <string>
#include <utility>
#include <vector>

#include "stream_gateway/signal.h"

namespace stream_gateway {

// Thread-safe store of the latest value for every known signal.
// Written by the decoder thread, read by the broker thread and by
// clients through the broker's GET command.
//
// In addition to the latest value, each signal keeps a bounded ring of
// recent updates so reconnecting subscribers can replay what they missed
// (see history_since). The ring is deliberately small and in-memory: it
// covers brief disconnects, not durable storage.
class SignalRepository {
public:
    // history_per_signal bounds how many recent updates are retained per
    // signal for replay; 0 disables history.
    explicit SignalRepository(std::size_t history_per_signal = 64);

    // Stores the update as the new latest value, bumps its sequence,
    // records it in the signal's replay history, and returns the stored
    // value so producers can forward the new sequence.
    SignalValue apply(const SignalUpdate& update);

    // Returns false when the signal is unknown.
    bool get(const std::string& name, SignalValue& out) const;

    // Snapshot of all known signals, ordered by name.
    [[nodiscard]] std::vector<std::pair<std::string, SignalValue>> snapshot() const;

    // Returns the retained updates for `name` with sequence > `since`,
    // oldest first. Sets `covered` to false when the signal is unknown or
    // `since` falls before the oldest retained sequence (entries were
    // evicted), in which case the returned list has a gap and the caller
    // must resynchronise instead of replaying. When covered is true the
    // replay is complete up to the newest applied sequence.
    [[nodiscard]] std::vector<SignalUpdate> history_since(
        const std::string& name, std::uint64_t since, bool& covered) const;

    // Transitions every signal with quality good and no update for at
    // least `age` into quality stale. Each signal transitions at most
    // once per stale episode; returns the transitions as updates so the
    // caller can forward them to subscribers.
    [[nodiscard]] std::vector<SignalUpdate> mark_stale_older_than(
        std::chrono::steady_clock::time_point now,
        std::chrono::steady_clock::duration age);

private:
    struct SignalEntry {
        SignalValue latest{};
        std::deque<SignalUpdate> history;
    };

    std::size_t history_per_signal_;
    mutable std::mutex mutex_;
    std::map<std::string, SignalEntry> values_;
};

}  // namespace stream_gateway
