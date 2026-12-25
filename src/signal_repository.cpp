#include "stream_gateway/signal_repository.h"

namespace stream_gateway {

SignalRepository::SignalRepository(std::size_t history_per_signal)
    : history_per_signal_(history_per_signal) {}

SignalValue SignalRepository::apply(const SignalUpdate& update) {
    std::lock_guard<std::mutex> lock(mutex_);

    SignalEntry& entry = values_[update.signal_name];
    SignalValue& slot = entry.latest;
    slot.value = update.value.value;
    slot.quality = update.value.quality;
    slot.updated_at = update.value.updated_at;
    slot.sequence += 1;

    if (history_per_signal_ > 0) {
        entry.history.push_back(SignalUpdate{update.signal_name, slot,
                                             update.is_alert});
        while (entry.history.size() > history_per_signal_) {
            entry.history.pop_front();
        }
    }
    return slot;
}

bool SignalRepository::get(const std::string& name, SignalValue& out) const {
    std::lock_guard<std::mutex> lock(mutex_);

    const auto it = values_.find(name);
    if (it == values_.end()) {
        return false;
    }
    out = it->second.latest;
    return true;
}

std::vector<std::pair<std::string, SignalValue>> SignalRepository::snapshot()
    const {
    std::lock_guard<std::mutex> lock(mutex_);
    std::vector<std::pair<std::string, SignalValue>> out;
    out.reserve(values_.size());
    for (const auto& [name, entry] : values_) {
        out.emplace_back(name, entry.latest);
    }
    return out;
}

std::vector<SignalUpdate> SignalRepository::history_since(
    const std::string& name, std::uint64_t since, bool& covered) const {
    std::lock_guard<std::mutex> lock(mutex_);
    covered = false;

    const auto it = values_.find(name);
    if (it == values_.end()) {
        return {};
    }
    const SignalEntry& entry = it->second;

    // Nothing missed: the caller already has the newest sequence.
    if (since >= entry.latest.sequence) {
        covered = true;
        return {};
    }
    if (entry.history.empty()) {
        return {};  // history disabled; cannot serve the gap
    }
    // Entries with sequence <= since may have been evicted; replaying would
    // silently skip them, so report the gap instead.
    if (since + 1 < entry.history.front().value.sequence) {
        return {};
    }

    covered = true;
    std::vector<SignalUpdate> out;
    for (const auto& update : entry.history) {
        if (update.value.sequence > since) {
            out.push_back(update);
        }
    }
    return out;
}

std::vector<SignalUpdate> SignalRepository::mark_stale_older_than(
    std::chrono::steady_clock::time_point now,
    std::chrono::steady_clock::duration age) {
    std::lock_guard<std::mutex> lock(mutex_);

    std::vector<SignalUpdate> transitions;
    for (auto& [name, entry] : values_) {
        SignalValue& value = entry.latest;
        if (value.quality != SignalQuality::good ||
            now - value.updated_at < age) {
            continue;
        }

        value.quality = SignalQuality::stale;
        transitions.push_back(SignalUpdate{name, value, false});
    }
    return transitions;
}

}  // namespace stream_gateway
