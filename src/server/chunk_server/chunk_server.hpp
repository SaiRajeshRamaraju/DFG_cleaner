#pragma once

#include "network/heartbeat/heartbeat_client.hpp"
#include "network/rpc/rpc_types.hpp"
#include "network/transport/tcp_transport.hpp"
#include "server/chunk_server/storage/chunk_store.hpp"

#include <atomic>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

namespace dfg::cluster_server {

// Listener, worker-pool, limit, timeout, and head heartbeat settings.
struct ChunkServerConfig {
    std::string bind_host = "0.0.0.0";
    uint16_t port = 0;
    std::string node_id;
    std::string advertise_host = "127.0.0.1";
    std::string head_endpoint;
    std::size_t worker_threads = 8;
    std::size_t max_pending_connections = 128;
    uint64_t max_chunk_size = dfg::protocol::MAX_CHUNK_PAYLOAD_LEN;
    int io_timeout_ms = 30000;
    bool heartbeat_enabled = true;
    int heartbeat_interval_ms = 3000;
    int heartbeat_timeout_ms = 2000;
    int heartbeat_max_backoff_ms = 15000;
};

// Data-plane chunk server managing listener lifecycle and bounded worker pool.
// RPC mechanics live in chunk_rpc_handlers.{hpp,cpp}.
class ChunkServer {
public:
    // Stores config and a non-owning store reference that must outlive server.
    ChunkServer(ChunkServerConfig config, dfg::storage::IChunkStore& store);

    // Stops and joins background threads before releasing resources.
    ~ChunkServer();

    ChunkServer(const ChunkServer&) = delete;
    ChunkServer& operator=(const ChunkServer&) = delete;

    // Idempotently binds the listener, starts worker/accept threads, and
    // optionally starts head heartbeats. Rolls back and throws on failure.
    void start();

    // Signals heartbeat, accept, and worker loops to shut down; idempotent.
    void stop() noexcept;

    // Joins heartbeat, accept, and worker threads and closes listener/wakeup.
    void wait();

    // Returns the bound TCP port (0 before start() binds the listener).
    [[nodiscard]] uint16_t port() const noexcept { return bound_port_; }

    // Returns true while the server is marked running.
    [[nodiscard]] bool is_running() const noexcept { return running_.load(); }

private:
    // Polls listener and wakeup fds, queueing connections or sending
    // ServerBusy when pending_queue_ is full.
    void accept_loop();

    // Pops connections from pending_queue_ under queue_mutex_ until stopped.
    void worker_loop();

    // Serves framed data-plane RPCs until EOF, timeout, error, or shutdown.
    void handle_connection(dfg::net::TcpStream stream);

    // Sends REGISTER_NODE to host:port; returns true if accepted.
    bool register_with_head(const std::string& host, uint16_t port,
                            int timeout_ms) const;

    ChunkServerConfig config_;
    dfg::storage::IChunkStore& store_;
    dfg::net::TcpListener listener_;
    std::unique_ptr<dfg::net::HeartbeatClient> heartbeat_;
    int wakeup_fd_ = -1;
    uint16_t bound_port_ = 0;

    std::atomic<bool> running_{false};
    std::thread accept_thread_;
    std::vector<std::thread> workers_;

    std::mutex queue_mutex_;
    std::condition_variable queue_cv_;
    std::deque<dfg::net::TcpStream> pending_queue_;
};

} // namespace dfg::cluster_server
