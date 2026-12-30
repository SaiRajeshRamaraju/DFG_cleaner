#include "network/heartbeat/heartbeat_client.hpp"

#include "network/rpc/rpc_codec.hpp"
#include "network/rpc/rpc_frame.hpp"
#include "network/transport/socket.hpp"
#include "network/transport/tcp_transport.hpp"

#include <algorithm>
#include <chrono>
#include <random>
#include <stdexcept>
#include <vector>

namespace dfg::net {
namespace {

using namespace dfg::protocol;

constexpr int kMinServerIntervalMs = 100;
constexpr int kMaxServerIntervalMs = 300000;

} // namespace

const char* heartbeat_state_str(HeartbeatState state) noexcept {
    switch (state) {
    case HeartbeatState::Stopped:
        return "STOPPED";
    case HeartbeatState::Unregistered:
        return "UNREGISTERED";
    case HeartbeatState::Healthy:
        return "HEALTHY";
    case HeartbeatState::Disconnected:
        return "DISCONNECTED";
    }
    return "UNKNOWN";
}

HeartbeatClient::HeartbeatClient(HeartbeatConfig config, RegisterFn register_fn,
                                 StateChangeFn on_state_change)
    : config_(std::move(config)), register_fn_(std::move(register_fn)),
      on_state_change_(std::move(on_state_change)) {
}

HeartbeatClient::~HeartbeatClient() {
    stop();
    wait();
}

void HeartbeatClient::start() {
    if (running_.load(std::memory_order_acquire))
        return;
    if (config_.node_id.empty()) {
        throw std::invalid_argument("HeartbeatClient: node_id must be set");
    }
    if (config_.interval_ms <= 0 || config_.io_timeout_ms <= 0 ||
        config_.max_backoff_ms < config_.interval_ms) {
        throw std::invalid_argument(
            "HeartbeatClient: invalid interval/timeout/backoff configuration");
    }
    const auto parsed = parse_host_port(config_.target_endpoint);
    if (!parsed.has_value() || parsed->second == 0) {
        throw std::invalid_argument(
            "HeartbeatClient: invalid target_endpoint '" +
            config_.target_endpoint + "'");
    }

    target_host_ = parsed->first;
    target_port_ = parsed->second;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        if (running_.exchange(true, std::memory_order_release))
            return;
    }
    thread_ = std::thread(&HeartbeatClient::run_loop, this);
}

void HeartbeatClient::stop() noexcept {
    {
        std::lock_guard<std::mutex> lock(mutex_);
        if (!running_.exchange(false, std::memory_order_release))
            return;
    }
    cv_.notify_all();
}

void HeartbeatClient::wait() {
    if (thread_.joinable()) {
        thread_.join();
    }
    set_state(HeartbeatState::Stopped, "stopped");
}

void HeartbeatClient::set_state(HeartbeatState next,
                                const std::string& detail) {
    const HeartbeatState prev =
        state_.exchange(next, std::memory_order_acq_rel);
    if (prev != next && on_state_change_) {
        on_state_change_(next, detail);
    }
}

bool HeartbeatClient::wait_interruptible(int delay_ms) {
    std::unique_lock<std::mutex> lock(mutex_);
    return !cv_.wait_for(lock, std::chrono::milliseconds(delay_ms), [this]() {
        return !running_.load(std::memory_order_acquire);
    });
}

int HeartbeatClient::compute_backoff_ms(int current_ms, int base_ms, int max_ms,
                                        bool jitter,
                                        uint32_t rand_pct) noexcept {
    const int base = std::max(1, base_ms);
    const int cap = std::max(base, max_ms);
    const int raw = (current_ms <= 0) ? base : std::min(current_ms, cap);
    if (!jitter)
        return raw;
    // Apply +/- 20% jitter using rand_pct in [0, 100].
    const int pct = static_cast<int>(std::min<uint32_t>(rand_pct, 100));
    const int64_t factor = 80 + (pct * 40) / 100;
    const int64_t scaled = (static_cast<int64_t>(raw) * factor) / 100;
    return static_cast<int>(std::clamp<int64_t>(scaled, 1, cap));
}

HeartbeatClient::BeatResult
HeartbeatClient::send_heartbeat(uint32_t& next_interval_ms_out) const {
    next_interval_ms_out = 0;
    try {
        TcpStream stream = TcpConnector::connect(target_host_, target_port_,
                                                 config_.io_timeout_ms);
        if (!send_frame(stream, MsgType::HEARTBEAT,
                        encode(HeartbeatRequest{config_.node_id}),
                        config_.io_timeout_ms)) {
            return BeatResult::Failed;
        }
        MessageHeader resp_hdr{};
        std::vector<uint8_t> resp_payload;
        if (!recv_frame(stream, resp_hdr, resp_payload, MAX_CONTROL_PAYLOAD_LEN,
                        config_.io_timeout_ms) ||
            static_cast<MsgType>(resp_hdr.msg_type) != MsgType::HEARTBEAT_ACK) {
            return BeatResult::Failed;
        }
        HeartbeatResponse ack;
        if (!decode(resp_payload.data(), resp_payload.size(), ack)) {
            return BeatResult::Failed;
        }
        next_interval_ms_out = ack.next_interval_ms;
        return ack.registered ? BeatResult::Healthy : BeatResult::NotRegistered;
    } catch (const std::exception&) {
        return BeatResult::Failed;
    }
}

void HeartbeatClient::run_loop() {
    std::mt19937 rng(std::random_device{}());
    std::uniform_int_distribution<uint32_t> pct_dist(0, 100);

    bool need_register = static_cast<bool>(register_fn_);
    std::size_t consecutive_misses = 0;
    int backoff_ms = config_.interval_ms;

    if (need_register) {
        set_state(HeartbeatState::Unregistered,
                  "registering with " + config_.target_endpoint);
    }

    while (running_.load(std::memory_order_acquire)) {
        if (need_register) {
            bool reg_ok = false;
            try {
                reg_ok = register_fn_(target_host_, target_port_,
                                      config_.io_timeout_ms);
            } catch (const std::exception&) {
                reg_ok = false;
            }
            if (!running_.load(std::memory_order_acquire))
                break;

            if (!reg_ok) {
                ++consecutive_misses;
                set_state(HeartbeatState::Unregistered,
                          "registration failed with " +
                              config_.target_endpoint);
                const int delay = compute_backoff_ms(
                    backoff_ms, config_.interval_ms, config_.max_backoff_ms,
                    config_.jitter, pct_dist(rng));
                backoff_ms = (backoff_ms > config_.max_backoff_ms / 2)
                                 ? config_.max_backoff_ms
                                 : (backoff_ms * 2);
                if (!wait_interruptible(delay))
                    break;
                continue;
            }

            need_register = false;
            consecutive_misses = 0;
            backoff_ms = config_.interval_ms;
            set_state(HeartbeatState::Healthy,
                      "registered with " + config_.target_endpoint);
            if (!wait_interruptible(config_.interval_ms))
                break;
            continue;
        }

        uint32_t server_interval_ms = 0;
        const BeatResult beat = send_heartbeat(server_interval_ms);
        if (!running_.load(std::memory_order_acquire))
            break;

        if (beat == BeatResult::Healthy) {
            consecutive_misses = 0;
            backoff_ms = config_.interval_ms;
            set_state(HeartbeatState::Healthy,
                      "heartbeat acknowledged by " + config_.target_endpoint);
            int sleep_ms = config_.interval_ms;
            if (server_interval_ms > 0) {
                sleep_ms =
                    std::clamp(static_cast<int>(server_interval_ms),
                               kMinServerIntervalMs, kMaxServerIntervalMs);
            }
            if (!wait_interruptible(sleep_ms))
                break;
            continue;
        }

        if (beat == BeatResult::NotRegistered && register_fn_) {
            // Re-register promptly once per cycle (e.g. target restarted);
            // if registration succeeds, run_loop waits one interval before the
            // next heartbeat so this cannot tight-loop.
            need_register = true;
            set_state(HeartbeatState::Unregistered,
                      "target reported unregistered: " +
                          config_.target_endpoint);
            continue;
        }

        ++consecutive_misses;
        set_state(HeartbeatState::Disconnected,
                  "heartbeat failed to " + config_.target_endpoint);
        if (register_fn_ && config_.reregister_after_misses > 0 &&
            consecutive_misses >= config_.reregister_after_misses) {
            need_register = true;
        }
        const int delay = compute_backoff_ms(backoff_ms, config_.interval_ms,
                                             config_.max_backoff_ms,
                                             config_.jitter, pct_dist(rng));
        backoff_ms = (backoff_ms > config_.max_backoff_ms / 2)
                         ? config_.max_backoff_ms
                         : (backoff_ms * 2);
        if (!wait_interruptible(delay))
            break;
    }
}

} // namespace dfg::net
