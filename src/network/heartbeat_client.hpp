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

enum class HeartbeatState {
    Stopped,
    Unregistered,
    Healthy,
    Disconnected
};

[[nodiscard]] const char* heartbeat_state_str(HeartbeatState state) noexcept;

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

    HeartbeatClient(HeartbeatConfig config, RegisterFn register_fn = {},
                    StateChangeFn on_state_change = {});
    ~HeartbeatClient();

    HeartbeatClient(const HeartbeatClient&) = delete;
    HeartbeatClient& operator=(const HeartbeatClient&) = delete;

    void start();
    void stop() noexcept;
    void wait();

    [[nodiscard]] bool is_running() const noexcept {
        return running_.load(std::memory_order_acquire);
    }
    [[nodiscard]] HeartbeatState state() const noexcept {
        return state_.load(std::memory_order_acquire);
    }

private:
    enum class BeatResult {
        Healthy,
        NotRegistered,
        Failed
    };

    void run_loop();
    BeatResult send_heartbeat(uint32_t& next_interval_ms_out) const;
    void set_state(HeartbeatState next, const std::string& detail);
    bool wait_interruptible(int delay_ms);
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
