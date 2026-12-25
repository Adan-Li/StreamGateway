#include "stream_gateway/can_decoder.h"

#include <utility>

namespace stream_gateway {
namespace {

const std::vector<SignalSpec>& empty_specs() {
    static const std::vector<SignalSpec> instance;
    return instance;
}

}  // namespace

void SignalDatabase::add(SignalSpec spec) {
    by_id_[spec.frame_id].push_back(std::move(spec));
}

const std::vector<SignalSpec>& SignalDatabase::specs_for(
    std::uint32_t frame_id) const {
    const auto it = by_id_.find(frame_id);
    return it == by_id_.end() ? empty_specs() : it->second;
}

SignalDatabase make_default_signal_database() {
    SignalDatabase database;

    // Frame 0x100: vehicle state. raw * 0.1 km/h, valid 0..250 km/h.
    database.add(SignalSpec{0x100, 0, 2, "vehicle_speed", 0.1, 0.0, 0.0, 250.0, false});
    // Battery percentage, valid 0..100.
    database.add(SignalSpec{0x100, 2, 1, "battery_level", 1.0, 0.0, 0.0, 100.0, false});
    // Door bitfield (raw value, all bits valid).
    database.add(SignalSpec{0x100, 3, 1, "door_status", 1.0, 0.0, 0.0, 255.0, false});

    // Frame 0x200: alert event. Every occurrence is an alert and must be
    // delivered to subscribers even if the consumer is slow.
    database.add(SignalSpec{0x200, 0, 1, "alert_code", 1.0, 0.0, 0.0, 255.0, true});

    return database;
}

std::vector<SignalUpdate> decode_frame(const CanFrame& frame,
                                       const SignalDatabase& database) {
    std::vector<SignalUpdate> updates;

    for (const SignalSpec& spec : database.specs_for(frame.id)) {
        if (static_cast<std::uint32_t>(spec.byte_offset) + spec.byte_count >
            frame.dlc) {
            continue;  // frame shorter than the spec requires
        }

        std::uint32_t raw = 0;
        for (int index = spec.byte_count - 1; index >= 0; --index) {
            raw = (raw << 8U) | frame.data[spec.byte_offset + index];
        }

        SignalUpdate update;
        update.signal_name = spec.name;
        update.is_alert = spec.is_alert;
        update.value.value = raw * spec.scale + spec.offset;
        update.value.quality =
            (update.value.value >= spec.min_value &&
             update.value.value <= spec.max_value)
                ? SignalQuality::good
                : SignalQuality::invalid;
        // Time the gateway observed the value. The frame's own timestamp
        // (log epoch) is reserved for future replay pacing and must not be
        // mixed with steady_clock::now().
        update.value.updated_at = std::chrono::steady_clock::now();
        updates.push_back(std::move(update));
    }

    return updates;
}

}  // namespace stream_gateway
