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
    HeadServer(HeadServerConfig config,
               dfg::metadata::IMetadataStore& metadata);
    ~HeadServer();

    HeadServer(const HeadServer&) = delete;
    HeadServer& operator=(const HeadServer&) = delete;

    void start();
    void stop() noexcept;
    void wait();

    [[nodiscard]] uint16_t port() const noexcept { return bound_port_; }
    [[nodiscard]] bool is_running() const noexcept { return running_.load(); }

private:
    struct ClientSession {
        dfg::net::TcpStream stream;
        std::vector<uint8_t> read_buf;
        std::vector<uint8_t> write_buf;
        std::size_t write_offset = 0;
        bool close_after_write = false;
    };

    void event_loop();
    void accept_clients();
    void handle_readable(int fd);
    void handle_writable(int fd);
    void drain_returned_streams();
    void close_session(int fd);
    void update_epoll_events(int fd, bool want_write, bool close_after = false);
    void queue_response(ClientSession& session, dfg::protocol::MsgType type,
                        const std::vector<uint8_t>& payload,
                        bool close_after = false);
    void queue_error(ClientSession& session,
                     dfg::protocol::MsgType error_msg_type,
                     dfg::protocol::ErrorCode code, const std::string& message,
                     bool close_after = false);
    bool process_session_buffer(int fd, ClientSession& session);
    bool enqueue_verification(const dfg::protocol::Sha512Digest& file_hash);

    void upload_worker_loop();
    void return_stream_to_epoll(dfg::net::TcpStream stream);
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
