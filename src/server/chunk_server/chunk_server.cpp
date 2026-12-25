#include "chunk_server.hpp"

#include <algorithm>
#include <array>
#include <cerrno>
#include <cstring>
#include <iostream>
#include <poll.h>
#include <sys/eventfd.h>
#include <unistd.h>

namespace dfg::cluster_server {
namespace {

using namespace dfg::protocol;

constexpr std::size_t kStreamBufSize = 65536;

bool send_error(dfg::net::TcpStream& stream, ErrorCode code, const std::string& msg, int timeout_ms) {
    ErrorPayload err{code, msg};
    return send_frame(stream, MsgType::ERROR_RESP, encode(err), timeout_ms);
}

bool stream_exact_to_writer(dfg::net::TcpStream& stream,
                            uint64_t total_len,
                            dfg::storage::IChunkWriteSession* writer,
                            int timeout_ms) {
    uint8_t buf[kStreamBufSize];
    uint64_t remaining = total_len;
    bool writer_ok = (writer != nullptr);

    while (remaining > 0) {
        const std::size_t want = static_cast<std::size_t>(std::min<uint64_t>(remaining, sizeof(buf)));
        if (!stream.recv_exact(buf, want, timeout_ms)) {
            return false;
        }
        if (writer_ok && !writer->append(buf, want)) {
            writer_ok = false;
        }
        remaining -= want;
    }
    return writer_ok;
}

bool send_chunk_write_response(dfg::net::TcpStream& stream,
                               const Sha512Digest& file_hash,
                               uint64_t chunk_index,
                               const dfg::storage::ChunkWriteOutcome& outcome,
                               int timeout_ms) {
    switch (outcome.status) {
        case dfg::storage::ChunkWriteStatus::Accepted: {
            ChunkAckPayload ack{file_hash, chunk_index, outcome.verified_sha256};
            return send_frame(stream, MsgType::CHUNK_ACCEPTED, encode(ack), timeout_ms);
        }
        case dfg::storage::ChunkWriteStatus::AlreadyPresent: {
            ChunkAckPayload ack{file_hash, chunk_index, outcome.verified_sha256};
            return send_frame(stream, MsgType::CHUNK_ALREADY_PRESENT, encode(ack), timeout_ms);
        }
        case dfg::storage::ChunkWriteStatus::SizeMismatch:
            return send_error(stream, ErrorCode::SizeMismatch, outcome.error_message, timeout_ms);
        case dfg::storage::ChunkWriteStatus::ChecksumMismatch:
            return send_error(stream, ErrorCode::ChecksumMismatch, outcome.error_message, timeout_ms);
        case dfg::storage::ChunkWriteStatus::Conflict:
            return send_error(stream, ErrorCode::Conflict, outcome.error_message, timeout_ms);
        case dfg::storage::ChunkWriteStatus::IoError:
            return send_error(stream, ErrorCode::StorageError, outcome.error_message, timeout_ms);
    }
    return false;
}

} // namespace

ChunkServer::ChunkServer(ChunkServerConfig config, dfg::storage::IChunkStore& store)
    : config_(std::move(config)), store_(store) {}

ChunkServer::~ChunkServer() {
    stop();
    wait();
}

void ChunkServer::start() {
    if (running_.exchange(true)) {
        return;
    }

    wakeup_fd_ = ::eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
    if (wakeup_fd_ < 0) {
        running_.store(false);
        throw std::system_error(errno, std::system_category(), "ChunkServer: eventfd failed");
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
        config_.node_id = config_.advertise_host + ":" + std::to_string(bound_port_);
    }

    const std::size_t n_workers = std::max<std::size_t>(1, config_.worker_threads);
    workers_.reserve(n_workers);
    for (std::size_t i = 0; i < n_workers; ++i) {
        workers_.emplace_back(&ChunkServer::worker_loop, this);
    }

    accept_thread_ = std::thread(&ChunkServer::accept_loop, this);

    if (!config_.head_endpoint.empty()) {
        if (!register_with_head()) {
            std::cerr << "[ChunkServer] warning: initial registration with head "
                      << config_.head_endpoint << " failed\n";
        }
    }
}

void ChunkServer::stop() noexcept {
    if (!running_.exchange(false)) {
        return;
    }
    if (wakeup_fd_ >= 0) {
        const uint64_t val = 1;
        const ssize_t ignored = ::write(wakeup_fd_, &val, sizeof(val));
        (void)ignored;
    }
    queue_cv_.notify_all();
    listener_.stop();
}

void ChunkServer::wait() {
    if (accept_thread_.joinable()) {
        accept_thread_.join();
    }
    for (auto& w : workers_) {
        if (w.joinable()) {
            w.join();
        }
    }
    workers_.clear();
    if (wakeup_fd_ >= 0) {
        ::close(wakeup_fd_);
        wakeup_fd_ = -1;
    }
}

bool ChunkServer::register_with_head() {
    const auto parsed = dfg::net::parse_host_port(config_.head_endpoint);
    if (!parsed) {
        return false;
    }
    try {
        dfg::net::TcpStream stream =
            dfg::net::TcpConnector::connect(parsed->first, parsed->second, 5000);
        RegisterNodeRequest req{config_.node_id, config_.advertise_host, bound_port_};
        if (!send_frame(stream, MsgType::REGISTER_NODE, encode(req), 5000)) {
            return false;
        }
        MessageHeader resp_hdr{};
        std::vector<uint8_t> resp_payload;
        if (!recv_frame(stream, resp_hdr, resp_payload, MAX_CONTROL_PAYLOAD_LEN, 5000)) {
            return false;
        }
        if (static_cast<MsgType>(resp_hdr.msg_type) != MsgType::REGISTER_NODE_ACK) {
            return false;
        }
        RegisterNodeResponse ack;
        return decode(resp_payload.data(), resp_payload.size(), ack) && ack.accepted;
    } catch (const std::exception&) {
        return false;
    }
}

void ChunkServer::accept_loop() {
    while (running_.load()) {
        pollfd pfds[2]{};
        pfds[0].fd = listener_.fd();
        pfds[0].events = POLLIN;
        pfds[1].fd = wakeup_fd_;
        pfds[1].events = POLLIN;

        if (pfds[0].fd < 0) {
            break;
        }

        const int rc = ::poll(pfds, 2, -1);
        if (rc < 0) {
            if (errno == EINTR) {
                continue;
            }
            break;
        }
        if ((pfds[1].revents & POLLIN) != 0 || !running_.load()) {
            break;
        }
        if ((pfds[0].revents & POLLIN) == 0) {
            continue;
        }

        while (running_.load()) {
            std::optional<dfg::net::TcpStream> accepted;
            try {
                accepted = listener_.accept();
            } catch (const std::system_error&) {
                break;
            }
            if (!accepted.has_value()) {
                break;
            }

            bool enqueued = false;
            {
                std::lock_guard<std::mutex> lock(queue_mutex_);
                if (pending_queue_.size() < config_.max_pending_connections) {
                    pending_queue_.push_back(std::move(*accepted));
                    enqueued = true;
                }
            }
            if (enqueued) {
                queue_cv_.notify_one();
            } else {
                send_error(*accepted, ErrorCode::ServerBusy, "chunk server queue full", 1000);
            }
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
            if (pending_queue_.empty()) {
                return;
            }
            stream = std::move(pending_queue_.front());
            pending_queue_.pop_front();
        }
        handle_connection(std::move(stream));
    }
}

void ChunkServer::handle_connection(dfg::net::TcpStream stream) {
    while (running_.load() && stream.is_valid()) {
        std::array<uint8_t, RPC_HEADER_SIZE> hdr_bytes{};
        if (!stream.recv_exact(hdr_bytes.data(), hdr_bytes.size(), config_.io_timeout_ms)) {
            break;
        }

        MessageHeader hdr{};
        if (!decode_header(hdr_bytes.data(), hdr_bytes.size(), hdr) || !validate_header(hdr)) {
            send_error(stream, ErrorCode::InvalidFrame, "invalid RPC header", 2000);
            break;
        }

        const auto type = static_cast<MsgType>(hdr.msg_type);
        if (type == MsgType::CHUNK_REPLICATION) {
            if (!handle_chunk_replication(stream, hdr)) {
                break;
            }
            continue;
        }

        if (hdr.payload_len > MAX_CONTROL_PAYLOAD_LEN) {
            send_error(stream, ErrorCode::InvalidFrame, "control payload exceeds limit", 2000);
            break;
        }

        std::vector<uint8_t> payload(static_cast<std::size_t>(hdr.payload_len));
        if (hdr.payload_len > 0 &&
            !stream.recv_exact(payload.data(), payload.size(), config_.io_timeout_ms)) {
            break;
        }

        bool keep_open = false;
        switch (type) {
            case MsgType::PING:
                keep_open = send_frame(stream, MsgType::PONG, nullptr, 0, config_.io_timeout_ms);
                break;
            case MsgType::DOWNLOAD_CHUNK:
                keep_open = handle_download_chunk(stream, payload);
                break;
            case MsgType::REPAIR_CHUNK:
                keep_open = handle_repair_chunk(stream, payload);
                break;
            case MsgType::DELETE_CHUNK:
                keep_open = handle_delete_chunk(stream, payload);
                break;
            default:
                keep_open = send_error(stream,
                                       ErrorCode::InvalidFrame,
                                       "unsupported data-plane message: " + msg_type_str(type),
                                       config_.io_timeout_ms);
                break;
        }

        if (!keep_open) {
            break;
        }
    }
}

bool ChunkServer::handle_chunk_replication(dfg::net::TcpStream& stream,
                                           const MessageHeader& hdr) {
    if (hdr.payload_len < CHUNK_REPLICATION_PREFIX_SIZE) {
        send_error(stream, ErrorCode::InvalidFrame, "CHUNK_REPLICATION payload too short", 2000);
        return false;
    }

    std::array<uint8_t, CHUNK_REPLICATION_PREFIX_SIZE> prefix_buf{};
    if (!stream.recv_exact(prefix_buf.data(), prefix_buf.size(), config_.io_timeout_ms)) {
        return false;
    }

    ChunkReplicationPrefix prefix{};
    if (!decode_prefix(prefix_buf.data(), prefix_buf.size(), prefix)) {
        send_error(stream, ErrorCode::InvalidFrame, "failed to decode CHUNK_REPLICATION prefix", 2000);
        return false;
    }

    if (prefix.chunk_size > config_.max_chunk_size ||
        prefix.chunk_size > prefix.file_size ||
        hdr.payload_len != CHUNK_REPLICATION_PREFIX_SIZE + prefix.chunk_size) {
        send_error(stream, ErrorCode::SizeMismatch, "declared chunk/file size mismatch or exceeds limit", 2000);
        return false;
    }

    auto writer = store_.begin_write(prefix.file_hash,
                                     prefix.order_id,
                                     prefix.expected_sha256,
                                     prefix.chunk_size);
    if (!writer) {
        (void)stream_exact_to_writer(stream, prefix.chunk_size, nullptr, config_.io_timeout_ms);
        return send_error(stream, ErrorCode::StorageError, "failed to open temp chunk file", config_.io_timeout_ms);
    }

    const bool streamed = stream_exact_to_writer(stream, prefix.chunk_size, writer.get(), config_.io_timeout_ms);
    if (!streamed) {
        writer->abort();
        // Peer may have disconnected mid-stream; avoid desynchronizing framing.
        return false;
    }

    const auto outcome = writer->commit();
    return send_chunk_write_response(stream, prefix.file_hash, prefix.order_id, outcome, config_.io_timeout_ms);
}

bool ChunkServer::handle_download_chunk(dfg::net::TcpStream& stream,
                                        const std::vector<uint8_t>& payload) {
    DownloadChunkRequest req;
    if (!decode(payload.data(), payload.size(), req)) {
        return send_error(stream, ErrorCode::InvalidFrame, "invalid DOWNLOAD_CHUNK payload", config_.io_timeout_ms);
    }

    auto handle = store_.open_read(req.file_hash, req.chunk_index);
    if (!handle.has_value()) {
        return send_error(stream, ErrorCode::NotFound, "chunk not found", config_.io_timeout_ms);
    }

    ByteWriter prefix_w;
    prefix_w.write_u64(handle->size());
    const auto prefix = prefix_w.take();

    const auto hdr_bytes = encode_header(make_header(
        MsgType::DOWNLOAD_RESP,
        static_cast<uint64_t>(prefix.size()) + handle->size()));
    if (!stream.send_all(hdr_bytes.data(), hdr_bytes.size(), config_.io_timeout_ms) ||
        !stream.send_all(prefix.data(), prefix.size(), config_.io_timeout_ms)) {
        return false;
    }

    return dfg::net::sendfile_all(stream.fd(), handle->fd(), 0, handle->size(), config_.io_timeout_ms);
}

bool ChunkServer::handle_repair_chunk(dfg::net::TcpStream& stream,
                                      const std::vector<uint8_t>& payload) {
    RepairChunkRequest req;
    if (!decode(payload.data(), payload.size(), req)) {
        return send_error(stream, ErrorCode::InvalidFrame, "invalid REPAIR_CHUNK payload", config_.io_timeout_ms);
    }
    if (req.expected_size > config_.max_chunk_size) {
        return send_error(stream, ErrorCode::SizeMismatch, "repair chunk exceeds max size", config_.io_timeout_ms);
    }

    try {
        dfg::net::TcpStream source = dfg::net::TcpConnector::connect(req.source_host, req.source_port, 5000);
        DownloadChunkRequest dl{req.file_hash, req.chunk_index};
        if (!send_frame(source, MsgType::DOWNLOAD_CHUNK, encode(dl), config_.io_timeout_ms)) {
            return send_error(stream, ErrorCode::ReplicaFailure, "failed to request source chunk", config_.io_timeout_ms);
        }

        std::array<uint8_t, RPC_HEADER_SIZE> hdr_bytes{};
        if (!source.recv_exact(hdr_bytes.data(), hdr_bytes.size(), config_.io_timeout_ms)) {
            return send_error(stream, ErrorCode::ReplicaFailure, "failed to read source response header", config_.io_timeout_ms);
        }
        MessageHeader resp_hdr{};
        if (!decode_header(hdr_bytes.data(), hdr_bytes.size(), resp_hdr) ||
            !validate_header(resp_hdr) ||
            static_cast<MsgType>(resp_hdr.msg_type) != MsgType::DOWNLOAD_RESP ||
            resp_hdr.payload_len != DOWNLOAD_RESP_PREFIX_SIZE + req.expected_size) {
            return send_error(stream, ErrorCode::ReplicaFailure, "unexpected or invalid source chunk response", config_.io_timeout_ms);
        }

        std::array<uint8_t, DOWNLOAD_RESP_PREFIX_SIZE> len_buf{};
        if (!source.recv_exact(len_buf.data(), len_buf.size(), config_.io_timeout_ms)) {
            return send_error(stream, ErrorCode::ReplicaFailure, "failed to read source chunk length", config_.io_timeout_ms);
        }
        uint64_t chunk_len = 0;
        ByteReader len_r(len_buf.data(), len_buf.size());
        if (!len_r.read_u64(chunk_len) || chunk_len != req.expected_size) {
            return send_error(stream, ErrorCode::SizeMismatch, "source chunk length mismatch", config_.io_timeout_ms);
        }

        auto writer = store_.begin_write(req.file_hash,
                                         req.chunk_index,
                                         req.expected_sha256,
                                         req.expected_size);
        if (!writer) {
            return send_error(stream, ErrorCode::StorageError, "failed to create temp file for repair", config_.io_timeout_ms);
        }

        if (!stream_exact_to_writer(source, req.expected_size, writer.get(), config_.io_timeout_ms)) {
            writer->abort();
            return send_error(stream, ErrorCode::ReplicaFailure, "failed streaming repair chunk from source", config_.io_timeout_ms);
        }

        const auto outcome = writer->commit();
        return send_chunk_write_response(stream, req.file_hash, req.chunk_index, outcome, config_.io_timeout_ms);
    } catch (const std::exception& e) {
        return send_error(stream, ErrorCode::ReplicaFailure, e.what(), config_.io_timeout_ms);
    }
}

bool ChunkServer::handle_delete_chunk(dfg::net::TcpStream& stream,
                                      const std::vector<uint8_t>& payload) {
    DeleteChunkRequest req;
    if (!decode(payload.data(), payload.size(), req)) {
        return send_error(stream, ErrorCode::InvalidFrame, "invalid DELETE_CHUNK payload", config_.io_timeout_ms);
    }
    const bool ok = store_.remove(req.file_hash, req.chunk_index);
    if (!ok) {
        return send_error(stream, ErrorCode::StorageError, "failed to delete chunk", config_.io_timeout_ms);
    }
    return send_frame(stream, MsgType::DELETE_CHUNK_ACK, nullptr, 0, config_.io_timeout_ms);
}

int run_chunk_server(uint16_t port, const std::string& storage_dir) {
    try {
        dfg::storage::FileChunkStore store(storage_dir);
        ChunkServerConfig cfg;
        cfg.port = port;
        ChunkServer server(std::move(cfg), store);
        server.start();
        std::cerr << "[ChunkServer] listening on port " << server.port()
                  << " storage=" << storage_dir << "\n";
        server.wait();
        return 0;
    } catch (const std::exception& e) {
        std::cerr << "[ChunkServer] fatal: " << e.what() << "\n";
        return -1;
    }
}

} // namespace dfg::cluster_server
