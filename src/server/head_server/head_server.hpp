#pragma once

#include "network/rpc/rpc_types.hpp"
#include "network/transport/tcp_transport.hpp"
#include "server/head_server/handlers/control_rpc_handler.hpp"
#include "server/head_server/metadata/metadata_types.hpp"
#include "server/head_server/workers/upload_forwarder.hpp"

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <mutex>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>

namespace dfg::head_server {

// Runtime configuration for HeadServer (listener, identity, replication,
// chunk-sizing policy, worker/queue bounds, timeouts, and intervals).
struct HeadServerConfig {
    std::string bind_host = "0.0.0.0";
    uint16_t port = 0;
    std::string head_id = "head-1";
    std::size_t replication_factor = 1;
    // 0 = server-owned tier policy (16 MiB for files <= 1 GiB, 64 MiB for files
    // > 1 GiB). Non-zero overrides the tier policy with a fixed chunk size
    // (useful for tests).
    uint64_t chunk_size_bytes = 0;
    uint64_t small_chunk_size = dfg::protocol::SMALL_CHUNK_SIZE;
    uint64_t large_chunk_size = dfg::protocol::LARGE_CHUNK_SIZE;
    uint64_t large_file_threshold = dfg::protocol::LARGE_FILE_THRESHOLD;
    uint32_t manifest_batch_size = dfg::protocol::DEFAULT_MANIFEST_BATCH_SIZE;
    uint32_t max_parallel_connections = 4;
    uint64_t max_chunk_size = dfg::protocol::MAX_CHUNK_PAYLOAD_LEN;
    std::size_t upload_workers = 4;
    std::size_t verify_workers = 2;
    std::size_t max_upload_queue = 64;
    std::size_t max_verify_queue = 64;
    int io_timeout_ms = 30000;
    std::chrono::seconds verification_lease{300};
    uint32_t heartbeat_interval_ms = 3000;
    // 0 disables node heartbeat expiry (useful for static-node setups/tests).
    std::chrono::milliseconds node_heartbeat_timeout{10000};
};

// Control-plane head server coordinating the epoll loop and bounded worker
// pools. RPC dispatch, zero-copy forwarding, and SHA-512 verification live in
// dedicated modules.
class HeadServer {
public:
    // Stores config and binds metadata (must outlive HeadServer and be
    // thread-safe), applying config.node_heartbeat_timeout.
    HeadServer(HeadServerConfig config,
               dfg::metadata::IMetadataStore& metadata);
    // Calls stop() and wait() to join workers and release descriptors.
    ~HeadServer();

    HeadServer(const HeadServer&) = delete;
    HeadServer& operator=(const HeadServer&) = delete;

    // Creates epoll/eventfd, binds the listener, spawns worker pools, and
    // starts the event thread. No-op if already running; rolls back and
    // throws std::system_error on setup failure.
    void start();
    // Requests asynchronous shutdown and wakes the event loop and workers.
    // Safe to call repeatedly.
    void stop() noexcept;
    // Joins the event and worker threads, closes descriptors, and clears
    // queues and sessions. Call after stop().
    void wait();

    // Returns the bound TCP port (0 before start() binds).
    [[nodiscard]] uint16_t port() const noexcept { return bound_port_; }
    // Returns whether the server run flag is currently set.
    [[nodiscard]] bool is_running() const noexcept { return running_.load(); }

private:
    // Per-connection state owned exclusively by the event loop thread.
    struct ClientSession {
        dfg::net::TcpStream stream;
        std::vector<uint8_t> read_buf;
        std::vector<uint8_t> write_buf;
        std::size_t write_offset = 0;
        bool close_after_write = false;
    };

    // Runs epoll_wait to accept clients, drain returned streams, and dispatch
    // readable/writable sessions.
    void event_loop();
    // Accepts all pending listener connections and registers them for
    // EPOLLIN.
    void accept_clients();
    // Reads RPC frames (or UPLOAD_CHUNK prefix only) into the session buffer,
    // dispatches them, and attempts an immediate write flush.
    void handle_readable(int fd);
    // Sends queued response bytes; closes on error, EOF, or close_after_write.
    void handle_writable(int fd);
    // Moves streams returned by upload workers under return_mutex_ back onto
    // epoll for EPOLLIN.
    void drain_returned_streams();
    // Removes fd from epoll and destroys its ClientSession.
    void close_session(int fd);
    // Updates epoll interest flags for fd; disables EPOLLIN when close_after
    // is true.
    void update_epoll_events(int fd, bool want_write, bool close_after = false);
    // Frames and appends a response and arms EPOLLOUT. Marks close_after_write
    // if buffering would exceed MAX_CONTROL_PAYLOAD_LEN + RPC_HEADER_SIZE.
    void queue_response(ClientSession& session, dfg::protocol::MsgType type,
                        const std::vector<uint8_t>& payload,
                        bool close_after = false);
    // Encodes an ErrorPayload and queues it via queue_response.
    void queue_error(ClientSession& session,
                     dfg::protocol::MsgType error_msg_type,
                     dfg::protocol::ErrorCode code, const std::string& message,
                     bool close_after = false);
    // Dispatches one complete RPC frame or hands a validated UPLOAD_CHUNK
    // stream to upload_queue_ (removing it from epoll). Returns false when
    // session ownership transferred to a worker.
    bool process_session_buffer(int fd, ClientSession& session);
    // Thread-safe bounded push into verify_queue_ under verify_mutex_.
    // Returns false when the queue is at max_verify_queue.
    bool enqueue_verification(const dfg::protocol::Sha512Digest& file_hash);

    // Worker thread draining upload_queue_ and running forward_chunk_upload.
    void upload_worker_loop();
    // Returns a reusable client stream to the event loop via return_mutex_
    // and wakeup_fd_; drops it if stopping or invalid.
    void return_stream_to_epoll(dfg::net::TcpStream stream);
    // Worker thread draining verify_queue_ and running verify_uploaded_file.
    void verify_worker_loop();

    HeadServerConfig config_;
    dfg::metadata::IMetadataStore& metadata_;
    ControlRpcHandler rpc_handler_;
    dfg::net::TcpListener listener_;
    int epoll_fd_ = -1;
    int wakeup_fd_ = -1;
    uint16_t bound_port_ = 0;

    std::atomic<bool> running_{false};
    std::thread event_thread_;
    std::vector<std::thread> upload_workers_;
    std::vector<std::thread> verify_workers_;

    std::unordered_map<int, ClientSession> sessions_;

    std::mutex return_mutex_;
    std::vector<dfg::net::TcpStream> returned_streams_;

    std::mutex upload_mutex_;
    std::condition_variable upload_cv_;
    std::deque<UploadTask> upload_queue_;

    std::mutex verify_mutex_;
    std::condition_variable verify_cv_;
    std::deque<dfg::protocol::Sha512Digest> verify_queue_;
};

} // namespace dfg::head_server
