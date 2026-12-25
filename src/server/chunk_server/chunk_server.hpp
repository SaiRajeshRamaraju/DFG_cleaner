#pragma once

#include "../../network/rpc.hpp"
#include "../../network/socket.hpp"
#include "chunk_store.hpp"

#include <atomic>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

namespace dfg::cluster_server {

struct ChunkServerConfig {
    std::string bind_host = "0.0.0.0";
    uint16_t port = 0;
    std::string node_id;
    std::string advertise_host = "127.0.0.1";
    std::string head_endpoint; // Optional host:port for startup REGISTER_NODE
    std::size_t worker_threads = 8;
    std::size_t max_pending_connections = 128;
    uint64_t max_chunk_size = dfg::protocol::MAX_CHUNK_PAYLOAD_LEN;
    int io_timeout_ms = 30000;
};

/**
 * Data-plane chunk server handling CHUNK_REPLICATION, DOWNLOAD_CHUNK,
 *        REPAIR_CHUNK, DELETE_CHUNK, and PING over a bounded worker pool.
 */
class ChunkServer {
public:
    ChunkServer(ChunkServerConfig config, dfg::storage::IChunkStore& store);
    ~ChunkServer();

    ChunkServer(const ChunkServer&) = delete;
    ChunkServer& operator=(const ChunkServer&) = delete;

    void start();
    void stop() noexcept;
    void wait();

    [[nodiscard]] uint16_t port() const noexcept { return bound_port_; }
    [[nodiscard]] bool is_running() const noexcept { return running_.load(); }

private:
    void accept_loop();
    void worker_loop();
    void handle_connection(dfg::net::TcpStream stream);

    bool handle_chunk_replication(dfg::net::TcpStream& stream,
                                  const dfg::protocol::MessageHeader& hdr);
    bool handle_download_chunk(dfg::net::TcpStream& stream,
                               const std::vector<uint8_t>& payload);
    bool handle_repair_chunk(dfg::net::TcpStream& stream,
                             const std::vector<uint8_t>& payload);
    bool handle_delete_chunk(dfg::net::TcpStream& stream,
                             const std::vector<uint8_t>& payload);
    bool register_with_head();

    ChunkServerConfig config_;
    dfg::storage::IChunkStore& store_;
    dfg::net::TcpListener listener_;
    int wakeup_fd_ = -1;
    uint16_t bound_port_ = 0;

    std::atomic<bool> running_{false};
    std::thread accept_thread_;
    std::vector<std::thread> workers_;

    std::mutex queue_mutex_;
    std::condition_variable queue_cv_;
    std::deque<dfg::net::TcpStream> pending_queue_;
};

int run_chunk_server(uint16_t port, const std::string& storage_dir);

} // namespace dfg::cluster_server
