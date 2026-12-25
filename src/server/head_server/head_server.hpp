#pragma once

#include "../../network/rpc.hpp"
#include "../../network/socket.hpp"
#include "metadata_store.hpp"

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
    uint64_t chunk_size_bytes = dfg::protocol::DEFAULT_CHUNK_SIZE;
    uint64_t max_chunk_size = dfg::protocol::MAX_CHUNK_PAYLOAD_LEN;
    std::size_t upload_workers = 4;
    std::size_t verify_workers = 2;
    std::size_t max_upload_queue = 64;
    std::size_t max_verify_queue = 64;
    int io_timeout_ms = 30000;
    std::chrono::seconds verification_lease{300};
};

/**
 * Control-plane head server using a non-blocking Linux `epoll` event loop
 *        for coordination RPCs, a bounded `splice()`/`tee()` worker pool for zero-copy
 *        chunk forwarding, and a bounded async worker pool for whole-file SHA-512 verification.
 */
class HeadServer {
public:
    HeadServer(HeadServerConfig config, dfg::metadata::IMetadataStore& metadata);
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

    struct UploadTask {
        dfg::net::TcpStream stream;
        dfg::protocol::UploadChunkPrefix prefix{};
        dfg::metadata::ChunkTransferPlan plan;
    };

    void event_loop();
    void accept_clients();
    void handle_readable(int fd);
    void handle_writable(int fd);
    void drain_returned_streams();
    void close_session(int fd);
    void update_epoll_events(int fd, bool want_write);
    void queue_response(ClientSession& session,
                        dfg::protocol::MsgType type,
                        const std::vector<uint8_t>& payload,
                        bool close_after = false);
    void queue_error(ClientSession& session,
                     dfg::protocol::MsgType error_msg_type,
                     dfg::protocol::ErrorCode code,
                     const std::string& message,
                     bool close_after = false);

    // Returns true if session stays in epoll loop; false if transferred to worker or closed.
    bool process_session_buffer(int fd, ClientSession& session);
    void dispatch_control_rpc(ClientSession& session,
                              dfg::protocol::MsgType type,
                              const std::vector<uint8_t>& payload);

    void upload_worker_loop();
    void process_upload_task(UploadTask task);
    void return_stream_to_epoll(dfg::net::TcpStream stream);

    void verify_worker_loop();
    void process_verification(const dfg::protocol::Sha512Digest& file_hash);

    HeadServerConfig config_;
    dfg::metadata::IMetadataStore& metadata_;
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

int run_head_server(int port);

} // namespace dfg::head_server
