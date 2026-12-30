#pragma once

#include <atomic>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <mutex>
#include <string>
#include <thread>

namespace dfg::net {

// Observable lifecycle and liveness state of HeartbeatClient.
enum class HeartbeatState {
    Stopped,
    Unregistered,
    Healthy,
    Disconnected
};

// Returns a static uppercase string for state (or "UNKNOWN").
[[nodiscard]] const char* heartbeat_state_str(HeartbeatState state) noexcept;

// Configuration for HeartbeatClient scheduling, timeouts, and retries.
struct HeartbeatConfig {
    std::string target_endpoint; // "host:port" or "[::1]:port"
    std::string node_id;         // stable sender identity
    int interval_ms = 3000;      // steady-state interval
    int io_timeout_ms = 2000;    // connect/send/recv timeout per tick
    int max_backoff_ms = 15000;  // exponential retry backoff cap
    std::size_t reregister_after_misses =
        3; // force register_fn after N consecutive misses (0 = only on
           // ACK.registered == false)
    bool jitter = true;
};

// Generic in-process background heartbeat reporter shared across planes
// (e.g. chunk -> head, head -> load balancer or external cluster).
// Sends liveness-only HEARTBEAT RPCs and invokes the optional register_fn when
// joining, when the target replies registered=false, or after repeated misses.
class HeartbeatClient {
public:
    using RegisterFn = std::function<bool(const std::string& host,
                                          uint16_t port, int timeout_ms)>;
    using StateChangeFn = std::function<void(HeartbeatState new_state,
                                             const std::string& detail)>;

    // Configures the client without starting its background thread.
    HeartbeatClient(HeartbeatConfig config, RegisterFn register_fn = {},
                    StateChangeFn on_state_change = {});
    // Calls stop() and wait() to join the worker thread.
    ~HeartbeatClient();

    HeartbeatClient(const HeartbeatClient&) = delete;
    HeartbeatClient& operator=(const HeartbeatClient&) = delete;

    // Validates config and starts the background thread (no-op if running).
    // Throws std::invalid_argument on empty node_id, bad endpoint, or invalid
    // timing parameters.
    void start();
    // Signals the background loop to exit and wakes any sleep; thread-safe.
    void stop() noexcept;
    // Joins the worker thread (if joinable) and sets state to Stopped.
    void wait();

    // Returns true while the client is marked running (atomic acquire).
    [[nodiscard]] bool is_running() const noexcept {
        return running_.load(std::memory_order_acquire);
    }
    // Returns the latest published HeartbeatState (atomic acquire).
    [[nodiscard]] HeartbeatState state() const noexcept {
        return state_.load(std::memory_order_acquire);
    }

private:
    // Outcome of a single HEARTBEAT RPC exchange.
    enum class BeatResult {
        Healthy,
        NotRegistered,
        Failed
    };

    // Worker loop managing registration, heartbeats, and retry backoff.
    void run_loop();
    // Connects and sends one HEARTBEAT RPC; writes ack.next_interval_ms on
    // decode success (0 otherwise). Never throws.
    BeatResult send_heartbeat(uint32_t& next_interval_ms_out) const;
    // Atomically updates state_ and invokes on_state_change_ on transitions.
    void set_state(HeartbeatState next, const std::string& detail);
    // Sleeps up to delay_ms unless stop() arrives; returns false if stopped.
    bool wait_interruptible(int delay_ms);
    // Clamps current_ms to [max(1, base_ms), max(base, max_ms)] and optionally
    // applies +/-20% jitter using rand_pct in [0, 100].
    static int compute_backoff_ms(int current_ms, int base_ms, int max_ms,
                                  bool jitter, uint32_t rand_pct) noexcept;

    HeartbeatConfig config_;
    RegisterFn register_fn_;
    StateChangeFn on_state_change_;
    std::string target_host_;
    uint16_t target_port_ = 0;

    std::atomic<bool> running_{false};
    std::atomic<HeartbeatState> state_{HeartbeatState::Stopped};
    std::thread thread_;
    std::mutex mutex_;
    std::condition_variable cv_;
};

} // namespace dfg::net
