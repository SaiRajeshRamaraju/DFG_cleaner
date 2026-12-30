#include "server/chunk_server/chunk_server.hpp"

#include "network/rpc/rpc_codec.hpp"
#include "network/rpc/rpc_frame.hpp"
#include "server/chunk_server/handlers/chunk_rpc_handlers.hpp"

#include <algorithm>
#include <array>
#include <cerrno>
#include <iostream>
#include <poll.h>
#include <sys/eventfd.h>
#include <unistd.h>

namespace dfg::cluster_server {

using namespace dfg::protocol;

ChunkServer::ChunkServer(ChunkServerConfig config,
                         dfg::storage::IChunkStore& store)
    : config_(std::move(config)), store_(store) {
}

ChunkServer::~ChunkServer() {
    stop();
    wait();
}

void ChunkServer::start() {
    if (running_.exchange(true))
        return;
    wakeup_fd_ = ::eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
    if (wakeup_fd_ < 0) {
        running_.store(false);
        throw std::system_error(errno, std::system_category(),
                                "ChunkServer: eventfd failed");
    }
    try {
        listener_.bind_and_listen(config_.bind_host, config_.port);
        bound_port_ = listener_.local_port();
    } catch (...) {
        ::close(wakeup_fd_);
        wakeup_fd_ = -1;
        running_.store(false);
        throw;
    }

    if (config_.node_id.empty()) {
        config_.node_id =
            config_.advertise_host + ":" + std::to_string(bound_port_);
    }

    const std::size_t n_workers =
        std::max<std::size_t>(1, config_.worker_threads);
    for (std::size_t i = 0; i < n_workers; ++i)
        workers_.emplace_back(&ChunkServer::worker_loop, this);
    accept_thread_ = std::thread(&ChunkServer::accept_loop, this);

    if (config_.heartbeat_enabled && !config_.head_endpoint.empty()) {
        dfg::net::HeartbeatConfig hb_cfg;
        hb_cfg.target_endpoint = config_.head_endpoint;
        hb_cfg.node_id = config_.node_id;
        hb_cfg.interval_ms = config_.heartbeat_interval_ms;
        hb_cfg.io_timeout_ms = config_.heartbeat_timeout_ms;
        hb_cfg.max_backoff_ms = config_.heartbeat_max_backoff_ms;

        heartbeat_ = std::make_unique<dfg::net::HeartbeatClient>(
            std::move(hb_cfg),
            [this](const std::string& host, uint16_t port, int timeout_ms) {
                return register_with_head(host, port, timeout_ms);
            },
            [](dfg::net::HeartbeatState state, const std::string& detail) {
                if (state != dfg::net::HeartbeatState::Stopped) {
                    std::cerr << "[ChunkServer] heartbeat="
                              << dfg::net::heartbeat_state_str(state) << ": "
                              << detail << "\n";
                }
            });
        try {
            heartbeat_->start();
        } catch (...) {
            stop();
            wait();
            throw;
        }
    }
}

void ChunkServer::stop() noexcept {
    if (heartbeat_)
        heartbeat_->stop();
    if (!running_.exchange(false))
        return;
    if (wakeup_fd_ >= 0) {
        const uint64_t val = 1;
        const ssize_t ignored = ::write(wakeup_fd_, &val, sizeof(val));
        (void)ignored;
    }
    queue_cv_.notify_all();
}

void ChunkServer::wait() {
    if (heartbeat_) {
        heartbeat_->wait();
        heartbeat_.reset();
    }
    if (accept_thread_.joinable())
        accept_thread_.join();
    listener_.stop();
    for (auto& w : workers_)
        if (w.joinable())
            w.join();
    workers_.clear();
    if (wakeup_fd_ >= 0) {
        ::close(wakeup_fd_);
        wakeup_fd_ = -1;
    }
}

bool ChunkServer::register_with_head(const std::string& host, uint16_t port,
                                     int timeout_ms) const {
    try {
        dfg::net::TcpStream stream =
            dfg::net::TcpConnector::connect(host, port, timeout_ms);
        if (!send_frame(stream, MsgType::REGISTER_NODE,
                        encode(RegisterNodeRequest{config_.node_id,
                                                   config_.advertise_host,
                                                   bound_port_}),
                        timeout_ms)) {
            return false;
        }
        MessageHeader resp_hdr{};
        std::vector<uint8_t> resp_payload;
        if (!recv_frame(stream, resp_hdr, resp_payload, MAX_CONTROL_PAYLOAD_LEN,
                        timeout_ms) ||
            static_cast<MsgType>(resp_hdr.msg_type) !=
                MsgType::REGISTER_NODE_ACK) {
            return false;
        }
        RegisterNodeResponse ack;
        return decode(resp_payload.data(), resp_payload.size(), ack) &&
               ack.accepted;
    } catch (const std::exception&) {
        return false;
    }
}

void ChunkServer::accept_loop() {
    while (running_.load()) {
        pollfd pfds[2]{{listener_.fd(), POLLIN, 0}, {wakeup_fd_, POLLIN, 0}};
        if (pfds[0].fd < 0)
            break;
        const int rc = ::poll(pfds, 2, -1);
        if (rc < 0) {
            if (errno == EINTR)
                continue;
            break;
        }
        if ((pfds[1].revents & POLLIN) != 0 || !running_.load())
            break;
        if ((pfds[0].revents & POLLIN) == 0)
            continue;

        while (running_.load()) {
            std::optional<dfg::net::TcpStream> accepted;
            try {
                accepted = listener_.accept();
            } catch (const std::system_error&) {
                break;
            }
            if (!accepted.has_value())
                break;

            bool enqueued = false;
            {
                std::lock_guard<std::mutex> lock(queue_mutex_);
                if (pending_queue_.size() < config_.max_pending_connections) {
                    pending_queue_.push_back(std::move(*accepted));
                    enqueued = true;
                }
            }
            if (enqueued)
                queue_cv_.notify_one();
            else
                send_chunk_error(*accepted, ErrorCode::ServerBusy,
                                 "chunk server queue full", 0);
        }
    }
}

void ChunkServer::worker_loop() {
    while (true) {
        dfg::net::TcpStream stream;
        {
            std::unique_lock<std::mutex> lock(queue_mutex_);
            queue_cv_.wait(lock, [this]() {
                return !pending_queue_.empty() || !running_.load();
            });
            if (pending_queue_.empty())
                return;
            stream = std::move(pending_queue_.front());
            pending_queue_.pop_front();
        }
        handle_connection(std::move(stream));
    }
}

void ChunkServer::handle_connection(dfg::net::TcpStream stream) {
    while (running_.load() && stream.is_valid()) {
        if (wakeup_fd_ >= 0) {
            pollfd pfds[2]{{stream.fd(), POLLIN, 0}, {wakeup_fd_, POLLIN, 0}};
            const int prc = ::poll(pfds, 2, config_.io_timeout_ms);
            if (prc < 0) {
                if (errno == EINTR)
                    continue;
                break;
            }
            if (prc == 0 || (pfds[1].revents & POLLIN) != 0 || !running_.load())
                break;
        }

        std::array<uint8_t, RPC_HEADER_SIZE> hdr_bytes{};
        if (!stream.recv_exact(hdr_bytes.data(), hdr_bytes.size(),
                               config_.io_timeout_ms))
            break;

        MessageHeader hdr{};
        if (!decode_header(hdr_bytes.data(), hdr_bytes.size(), hdr) ||
            !validate_header(hdr)) {
            send_chunk_error(stream, ErrorCode::InvalidFrame,
                             "invalid RPC header", 2000);
            break;
        }

        const auto type = static_cast<MsgType>(hdr.msg_type);
        if (type == MsgType::CHUNK_REPLICATION) {
            if (!handle_chunk_replication(stream, hdr, store_,
                                          config_.max_chunk_size,
                                          config_.io_timeout_ms))
                break;
            continue;
        }

        if (hdr.payload_len > MAX_CONTROL_PAYLOAD_LEN) {
            send_chunk_error(stream, ErrorCode::InvalidFrame,
                             "control payload exceeds limit", 2000);
            break;
        }
        std::vector<uint8_t> payload(static_cast<std::size_t>(hdr.payload_len));
        if (hdr.payload_len > 0 &&
            !stream.recv_exact(payload.data(), payload.size(),
                               config_.io_timeout_ms))
            break;

        bool keep_open = false;
        switch (type) {
        case MsgType::PING:
            keep_open = send_frame(stream, MsgType::PONG, nullptr, 0,
                                   config_.io_timeout_ms);
            break;
        case MsgType::DOWNLOAD_CHUNK:
            keep_open = handle_download_chunk(stream, payload, store_,
                                              config_.io_timeout_ms);
            break;
        case MsgType::REPAIR_CHUNK:
            keep_open = handle_repair_chunk(stream, payload, store_,
                                            config_.max_chunk_size,
                                            config_.io_timeout_ms);
            break;
        case MsgType::DELETE_CHUNK:
            keep_open = handle_delete_chunk(stream, payload, store_,
                                            config_.io_timeout_ms);
            break;
        default:
            keep_open = send_chunk_error(stream, ErrorCode::InvalidFrame,
                                         "unsupported data-plane message: " +
                                             msg_type_str(type),
                                         config_.io_timeout_ms);
            break;
        }
        if (!keep_open)
            break;
    }
}

} // namespace dfg::cluster_server
