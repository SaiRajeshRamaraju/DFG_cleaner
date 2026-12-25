#include "head_server.hpp"

#include <algorithm>
#include <array>
#include <cerrno>
#include <cstring>
#include <iostream>
#include <sys/epoll.h>
#include <sys/eventfd.h>
#include <unistd.h>

namespace dfg::head_server {
namespace {

using namespace dfg::protocol;

constexpr int kMaxEpollEvents = 1024;
constexpr std::size_t kReadScratchSize = 65536;

void signal_eventfd(int fd) noexcept {
    if (fd < 0) return;
    const uint64_t one = 1;
    const ssize_t ignored = ::write(fd, &one, sizeof(one));
    (void)ignored;
}

void drain_eventfd(int fd) noexcept {
    uint64_t val = 0;
    while (::read(fd, &val, sizeof(val)) > 0) {
    }
}

bool drain_socket_bytes(dfg::net::TcpStream& stream, uint64_t total_len, int timeout_ms) {
    uint8_t scratch[kReadScratchSize];
    uint64_t remaining = total_len;
    while (remaining > 0) {
        const std::size_t want = static_cast<std::size_t>(
            std::min<uint64_t>(remaining, sizeof(scratch)));
        if (!stream.recv_exact(scratch, want, timeout_ms)) {
            return false;
        }
        remaining -= want;
    }
    return true;
}

bool send_upload_error(dfg::net::TcpStream& stream,
                       MsgType type,
                       ErrorCode code,
                       const std::string& message,
                       int timeout_ms) {
    ErrorPayload err{code, message};
    return send_frame(stream, type, encode(err), timeout_ms);
}

bool try_repair_replica(const NodeEndpoint& target,
                        const NodeEndpoint& source,
                        const Sha512Digest& file_hash,
                        uint64_t chunk_index,
                        const Sha256Digest& expected_sha256,
                        uint64_t expected_size,
                        int timeout_ms) {
    try {
        dfg::net::TcpStream conn = dfg::net::TcpConnector::connect(target.host, target.port, 5000);
        RepairChunkRequest req{
            file_hash,
            chunk_index,
            expected_sha256,
            expected_size,
            source.host,
            source.port
        };
        if (!send_frame(conn, MsgType::REPAIR_CHUNK, encode(req), timeout_ms)) {
            return false;
        }
        MessageHeader resp_hdr{};
        std::vector<uint8_t> resp_payload;
        if (!recv_frame(conn, resp_hdr, resp_payload, MAX_CONTROL_PAYLOAD_LEN, timeout_ms)) {
            return false;
        }
        const auto rtype = static_cast<MsgType>(resp_hdr.msg_type);
        if (rtype != MsgType::CHUNK_ACCEPTED && rtype != MsgType::CHUNK_ALREADY_PRESENT) {
            return false;
        }
        ChunkAckPayload ack;
        return decode(resp_payload.data(), resp_payload.size(), ack) &&
               ack.file_hash == file_hash &&
               ack.chunk_index == chunk_index &&
               ack.verified_sha256 == expected_sha256;
    } catch (const std::exception&) {
        return false;
    }
}

bool fetch_and_verify_chunk(const dfg::metadata::VerificationChunkPlan& chunk_plan,
                            const Sha512Digest& file_hash,
                            std::size_t preferred_replica_offset,
                            dfg::crypto::IncrementalHasher& file_sha512,
                            uint64_t& bytes_added_out,
                            int timeout_ms,
                            std::string& error_out) {
    bytes_added_out = 0;
    if (chunk_plan.replicas.empty()) {
        error_out = "no accepted replicas for chunk " + std::to_string(chunk_plan.chunk_index);
        return false;
    }

    const std::size_t num_replicas = chunk_plan.replicas.size();
    for (std::size_t r = 0; r < num_replicas; ++r) {
        const auto& replica = chunk_plan.replicas[(preferred_replica_offset + r) % num_replicas];
        try {
            dfg::net::TcpStream conn = dfg::net::TcpConnector::connect(replica.host, replica.port, 5000);
            DownloadChunkRequest req{file_hash, chunk_plan.chunk_index};
            if (!send_frame(conn, MsgType::DOWNLOAD_CHUNK, encode(req), timeout_ms)) {
                continue;
            }

            std::array<uint8_t, RPC_HEADER_SIZE> hdr_bytes{};
            if (!conn.recv_exact(hdr_bytes.data(), hdr_bytes.size(), timeout_ms)) {
                continue;
            }
            MessageHeader hdr{};
            if (!decode_header(hdr_bytes.data(), hdr_bytes.size(), hdr) ||
                !validate_header(hdr) ||
                static_cast<MsgType>(hdr.msg_type) != MsgType::DOWNLOAD_RESP ||
                hdr.payload_len != DOWNLOAD_RESP_PREFIX_SIZE + chunk_plan.expected_size) {
                continue;
            }

            std::array<uint8_t, DOWNLOAD_RESP_PREFIX_SIZE> len_buf{};
            if (!conn.recv_exact(len_buf.data(), len_buf.size(), timeout_ms)) {
                continue;
            }
            ByteReader len_r(len_buf.data(), len_buf.size());
            uint64_t chunk_len = 0;
            if (!len_r.read_u64(chunk_len) || chunk_len != chunk_plan.expected_size) {
                continue;
            }

            dfg::crypto::IncrementalHasher chunk_sha256(dfg::crypto::HashAlgorithm::Sha256);
            uint8_t buf[kReadScratchSize];
            uint64_t remaining = chunk_len;
            bool ok = true;
            // Read only after checking alternate fallback; only update file_sha512 on verified chunk.
            // To avoid buffering a 16 MiB chunk in RAM, we hash in a single pass when only one
            // replica is attempted, and on mismatch the outer loop restarts verification cleanly.
            while (remaining > 0) {
                const std::size_t want = static_cast<std::size_t>(
                    std::min<uint64_t>(remaining, sizeof(buf)));
                if (!conn.recv_exact(buf, want, timeout_ms)) {
                    ok = false;
                    break;
                }
                chunk_sha256.update(buf, want);
                file_sha512.update(buf, want);
                remaining -= want;
            }

            if (!ok) {
                error_out = "stream interrupted while verifying chunk " +
                            std::to_string(chunk_plan.chunk_index);
                return false;
            }

            const auto digest = chunk_sha256.finalize();
            if (digest.size() != chunk_plan.expected_sha256.size() ||
                std::memcmp(digest.data(), chunk_plan.expected_sha256.data(), digest.size()) != 0) {
                error_out = "chunk SHA-256 mismatch during whole-file verification at index " +
                            std::to_string(chunk_plan.chunk_index);
                return false;
            }

            bytes_added_out = chunk_len;
            return true;
        } catch (const std::exception& e) {
            error_out = e.what();
        }
    }

    if (error_out.empty()) {
        error_out = "failed to fetch chunk " + std::to_string(chunk_plan.chunk_index);
    }
    return false;
}

} // namespace

HeadServer::HeadServer(HeadServerConfig config, dfg::metadata::IMetadataStore& metadata)
    : config_(std::move(config)), metadata_(metadata) {}

HeadServer::~HeadServer() {
    stop();
    wait();
}

void HeadServer::start() {
    if (running_.exchange(true)) {
        return;
    }

    epoll_fd_ = ::epoll_create1(EPOLL_CLOEXEC);
    if (epoll_fd_ < 0) {
        running_.store(false);
        throw std::system_error(errno, std::system_category(), "HeadServer: epoll_create1 failed");
    }

    wakeup_fd_ = ::eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
    if (wakeup_fd_ < 0) {
        ::close(epoll_fd_);
        epoll_fd_ = -1;
        running_.store(false);
        throw std::system_error(errno, std::system_category(), "HeadServer: eventfd failed");
    }

    try {
        listener_.bind_and_listen(config_.bind_host, config_.port);
        bound_port_ = listener_.local_port();

        epoll_event listen_ev{};
        listen_ev.events = EPOLLIN;
        listen_ev.data.fd = listener_.fd();
        if (::epoll_ctl(epoll_fd_, EPOLL_CTL_ADD, listener_.fd(), &listen_ev) < 0) {
            throw std::system_error(errno, std::system_category(), "HeadServer: epoll_ctl add listener failed");
        }

        epoll_event wake_ev{};
        wake_ev.events = EPOLLIN;
        wake_ev.data.fd = wakeup_fd_;
        if (::epoll_ctl(epoll_fd_, EPOLL_CTL_ADD, wakeup_fd_, &wake_ev) < 0) {
            throw std::system_error(errno, std::system_category(), "HeadServer: epoll_ctl add wakeup failed");
        }
    } catch (...) {
        listener_.stop();
        ::close(wakeup_fd_);
        wakeup_fd_ = -1;
        ::close(epoll_fd_);
        epoll_fd_ = -1;
        running_.store(false);
        throw;
    }

    const std::size_t n_upload = std::max<std::size_t>(1, config_.upload_workers);
    upload_workers_.reserve(n_upload);
    for (std::size_t i = 0; i < n_upload; ++i) {
        upload_workers_.emplace_back(&HeadServer::upload_worker_loop, this);
    }

    const std::size_t n_verify = std::max<std::size_t>(1, config_.verify_workers);
    verify_workers_.reserve(n_verify);
    for (std::size_t i = 0; i < n_verify; ++i) {
        verify_workers_.emplace_back(&HeadServer::verify_worker_loop, this);
    }

    event_thread_ = std::thread(&HeadServer::event_loop, this);
}

void HeadServer::stop() noexcept {
    if (!running_.exchange(false)) {
        return;
    }
    signal_eventfd(wakeup_fd_);
    upload_cv_.notify_all();
    verify_cv_.notify_all();
    listener_.stop();
}

void HeadServer::wait() {
    if (event_thread_.joinable()) {
        event_thread_.join();
    }
    for (auto& w : upload_workers_) {
        if (w.joinable()) w.join();
    }
    upload_workers_.clear();

    for (auto& w : verify_workers_) {
        if (w.joinable()) w.join();
    }
    verify_workers_.clear();

    sessions_.clear();
    {
        std::lock_guard<std::mutex> lock(return_mutex_);
        returned_streams_.clear();
    }
    {
        std::lock_guard<std::mutex> lock(upload_mutex_);
        upload_queue_.clear();
    }
    {
        std::lock_guard<std::mutex> lock(verify_mutex_);
        verify_queue_.clear();
    }

    if (wakeup_fd_ >= 0) {
        ::close(wakeup_fd_);
        wakeup_fd_ = -1;
    }
    if (epoll_fd_ >= 0) {
        ::close(epoll_fd_);
        epoll_fd_ = -1;
    }
}

void HeadServer::event_loop() {
    std::vector<epoll_event> events(kMaxEpollEvents);

    while (running_.load()) {
        const int nfds = ::epoll_wait(epoll_fd_, events.data(), kMaxEpollEvents, -1);
        if (nfds < 0) {
            if (errno == EINTR) {
                continue;
            }
            break;
        }

        for (int i = 0; i < nfds; ++i) {
            const int active_fd = events[i].data.fd;
            const uint32_t ev = events[i].events;

            if (active_fd == wakeup_fd_) {
                drain_eventfd(wakeup_fd_);
                if (!running_.load()) {
                    return;
                }
                drain_returned_streams();
                continue;
            }

            if (active_fd == listener_.fd()) {
                accept_clients();
                continue;
            }

            if ((ev & (EPOLLERR | EPOLLHUP)) != 0 && (ev & EPOLLIN) == 0) {
                close_session(active_fd);
                continue;
            }

            if ((ev & EPOLLIN) != 0) {
                handle_readable(active_fd);
            }
            if ((ev & EPOLLOUT) != 0 && sessions_.count(active_fd) != 0) {
                handle_writable(active_fd);
            }
        }
    }
}

void HeadServer::accept_clients() {
    while (running_.load() && listener_.is_listening()) {
        std::optional<dfg::net::TcpStream> accepted;
        try {
            accepted = listener_.accept();
        } catch (const std::system_error&) {
            break;
        }
        if (!accepted.has_value()) {
            break;
        }

        const int cfd = accepted->fd();
        epoll_event ev{};
        ev.events = EPOLLIN;
        ev.data.fd = cfd;
        if (::epoll_ctl(epoll_fd_, EPOLL_CTL_ADD, cfd, &ev) < 0) {
            continue;
        }

        ClientSession session;
        session.stream = std::move(*accepted);
        sessions_.emplace(cfd, std::move(session));
    }
}

void HeadServer::drain_returned_streams() {
    std::vector<dfg::net::TcpStream> to_add;
    {
        std::lock_guard<std::mutex> lock(return_mutex_);
        to_add.swap(returned_streams_);
    }

    for (auto& stream : to_add) {
        if (!stream.is_valid()) {
            continue;
        }
        const int fd = stream.fd();
        epoll_event ev{};
        ev.events = EPOLLIN;
        ev.data.fd = fd;
        if (::epoll_ctl(epoll_fd_, EPOLL_CTL_ADD, fd, &ev) < 0) {
            continue;
        }
        ClientSession session;
        session.stream = std::move(stream);
        sessions_.emplace(fd, std::move(session));
    }
}

void HeadServer::close_session(int fd) {
    ::epoll_ctl(epoll_fd_, EPOLL_CTL_DEL, fd, nullptr);
    sessions_.erase(fd);
}

void HeadServer::update_epoll_events(int fd, bool want_write) {
    epoll_event ev{};
    ev.events = static_cast<uint32_t>(EPOLLIN) | (want_write ? static_cast<uint32_t>(EPOLLOUT) : 0U);
    ev.data.fd = fd;
    ::epoll_ctl(epoll_fd_, EPOLL_CTL_MOD, fd, &ev);
}

void HeadServer::queue_response(ClientSession& session,
                                MsgType type,
                                const std::vector<uint8_t>& payload,
                                bool close_after) {
    const auto hdr = encode_header(make_header(type, static_cast<uint64_t>(payload.size())));
    session.write_buf.insert(session.write_buf.end(), hdr.begin(), hdr.end());
    if (!payload.empty()) {
        session.write_buf.insert(session.write_buf.end(), payload.begin(), payload.end());
    }
    if (close_after) {
        session.close_after_write = true;
    }
    update_epoll_events(session.stream.fd(), true);
}

void HeadServer::queue_error(ClientSession& session,
                             MsgType error_msg_type,
                             ErrorCode code,
                             const std::string& message,
                             bool close_after) {
    ErrorPayload err{code, message};
    queue_response(session, error_msg_type, encode(err), close_after);
}

void HeadServer::handle_writable(int fd) {
    auto it = sessions_.find(fd);
    if (it == sessions_.end()) {
        return;
    }
    ClientSession& session = it->second;

    while (session.write_offset < session.write_buf.size()) {
        const std::size_t rem = session.write_buf.size() - session.write_offset;
        try {
            const auto sent = session.stream.send(session.write_buf.data() + session.write_offset, rem);
            if (!sent.has_value()) {
                return; // EAGAIN; wait for next EPOLLOUT
            }
            if (*sent == 0) {
                close_session(fd);
                return;
            }
            session.write_offset += *sent;
        } catch (const std::system_error&) {
            close_session(fd);
            return;
        }
    }

    session.write_buf.clear();
    session.write_offset = 0;

    if (session.close_after_write) {
        close_session(fd);
        return;
    }
    update_epoll_events(fd, false);
}

void HeadServer::handle_readable(int fd) {
    auto it = sessions_.find(fd);
    if (it == sessions_.end()) {
        return;
    }
    ClientSession& session = it->second;

    while (true) {
        // Compute exact bounded byte count needed so we NEVER read past an UPLOAD_CHUNK prefix
        // into userspace (leaving the raw chunk payload in kernel socket buffers for splice()).
        std::size_t want = 0;
        if (session.read_buf.size() < RPC_HEADER_SIZE) {
            want = RPC_HEADER_SIZE - session.read_buf.size();
        } else {
            MessageHeader hdr{};
            if (!decode_header(session.read_buf.data(), session.read_buf.size(), hdr) ||
                !validate_header(hdr)) {
                queue_error(session, MsgType::ERROR_RESP, ErrorCode::InvalidFrame, "invalid RPC header", true);
                handle_writable(fd);
                return;
            }

            if (static_cast<MsgType>(hdr.msg_type) == MsgType::UPLOAD_CHUNK) {
                if (hdr.payload_len < UPLOAD_CHUNK_PREFIX_SIZE ||
                    hdr.payload_len > UPLOAD_CHUNK_PREFIX_SIZE + config_.max_chunk_size) {
                    queue_error(session, MsgType::ERROR_RESP, ErrorCode::SizeMismatch,
                                "UPLOAD_CHUNK payload length out of bounds", true);
                    handle_writable(fd);
                    return;
                }
                const std::size_t target = RPC_HEADER_SIZE + UPLOAD_CHUNK_PREFIX_SIZE;
                if (session.read_buf.size() < target) {
                    want = target - session.read_buf.size();
                }
            } else {
                if (hdr.payload_len > MAX_CONTROL_PAYLOAD_LEN) {
                    queue_error(session, MsgType::ERROR_RESP, ErrorCode::InvalidFrame,
                                "control payload exceeds limit", true);
                    handle_writable(fd);
                    return;
                }
                const std::size_t target = RPC_HEADER_SIZE + static_cast<std::size_t>(hdr.payload_len);
                if (session.read_buf.size() < target) {
                    want = target - session.read_buf.size();
                }
            }
        }

        if (want > 0) {
            const std::size_t old_size = session.read_buf.size();
            const std::size_t chunk_want = std::min(want, kReadScratchSize);
            session.read_buf.resize(old_size + chunk_want);

            std::optional<std::size_t> recvd;
            try {
                recvd = session.stream.recv(session.read_buf.data() + old_size, chunk_want);
            } catch (const std::system_error&) {
                close_session(fd);
                return;
            }

            if (!recvd.has_value()) {
                session.read_buf.resize(old_size);
                return; // EAGAIN
            }
            if (*recvd == 0) {
                close_session(fd);
                return; // EOF
            }
            session.read_buf.resize(old_size + *recvd);
            if (*recvd < chunk_want) {
                return;
            }
        }

        if (!process_session_buffer(fd, session)) {
            return; // Session was moved to worker pool or closed
        }
        // Flush any queued response immediately.
        if (!session.write_buf.empty()) {
            handle_writable(fd);
            if (sessions_.count(fd) == 0) {
                return;
            }
        }
    }
}

bool HeadServer::process_session_buffer(int fd, ClientSession& session) {
    if (session.read_buf.size() < RPC_HEADER_SIZE) {
        return true;
    }

    MessageHeader hdr{};
    if (!decode_header(session.read_buf.data(), session.read_buf.size(), hdr) ||
        !validate_header(hdr)) {
        queue_error(session, MsgType::ERROR_RESP, ErrorCode::InvalidFrame, "invalid RPC header", true);
        return true;
    }

    const auto type = static_cast<MsgType>(hdr.msg_type);

    if (type == MsgType::UPLOAD_CHUNK) {
        const std::size_t need = RPC_HEADER_SIZE + UPLOAD_CHUNK_PREFIX_SIZE;
        if (session.read_buf.size() < need) {
            return true;
        }

        UploadChunkPrefix prefix{};
        if (!decode_prefix(session.read_buf.data() + RPC_HEADER_SIZE,
                           UPLOAD_CHUNK_PREFIX_SIZE,
                           prefix)) {
            queue_error(session, MsgType::ERROR_RESP, ErrorCode::InvalidFrame,
                        "invalid UPLOAD_CHUNK prefix", true);
            return true;
        }
        session.read_buf.clear();

        if (!metadata_.is_available()) {
            queue_error(session, MsgType::METADATA_UNAVAILABLE, ErrorCode::MetadataUnavailable,
                        "metadata store unavailable", true);
            return true;
        }

        if (hdr.payload_len != UPLOAD_CHUNK_PREFIX_SIZE + prefix.chunk_size ||
            prefix.chunk_size > config_.max_chunk_size) {
            queue_error(session, MsgType::ERROR_RESP, ErrorCode::SizeMismatch,
                        "declared chunk size mismatch", true);
            return true;
        }

        if (prefix.chunk_size > prefix.file_size) {
            queue_error(session, MsgType::ERROR_RESP, ErrorCode::SizeMismatch,
                        "chunk_size cannot exceed file_size", true);
            return true;
        }

        auto plan = metadata_.get_chunk_transfer_plan(
            prefix.file_hash, prefix.order_id, config_.replication_factor);
        if (!plan.ok) {
            const MsgType err_type = (plan.error_code == ErrorCode::MetadataUnavailable)
                ? MsgType::METADATA_UNAVAILABLE
                : MsgType::ERROR_RESP;
            queue_error(session, err_type, plan.error_code, plan.error_message, true);
            return true;
        }
        if (prefix.file_size != plan.file_size_bytes) {
            queue_error(session, MsgType::ERROR_RESP, ErrorCode::SizeMismatch,
                        "chunk file_size does not match registered file size", true);
            return true;
        }
        if (prefix.chunk_size != plan.expected_size) {
            queue_error(session, MsgType::ERROR_RESP, ErrorCode::SizeMismatch,
                        "chunk payload length does not match finalized manifest", true);
            return true;
        }

        // Detach client fd from epoll and hand off to bounded zero-copy worker pool.
        ::epoll_ctl(epoll_fd_, EPOLL_CTL_DEL, fd, nullptr);
        UploadTask task{std::move(session.stream), prefix, std::move(plan)};
        sessions_.erase(fd);

        bool enqueued = false;
        {
            std::lock_guard<std::mutex> lock(upload_mutex_);
            if (upload_queue_.size() < config_.max_upload_queue) {
                upload_queue_.push_back(std::move(task));
                enqueued = true;
            }
        }
        if (enqueued) {
            upload_cv_.notify_one();
        } else {
            send_upload_error(task.stream, MsgType::SERVER_BUSY, ErrorCode::ServerBusy,
                              "head server upload queue full", 1000);
        }
        return false;
    }

    const std::size_t need = RPC_HEADER_SIZE + static_cast<std::size_t>(hdr.payload_len);
    if (session.read_buf.size() < need) {
        return true;
    }

    std::vector<uint8_t> payload(session.read_buf.begin() + RPC_HEADER_SIZE,
                                 session.read_buf.begin() + static_cast<std::ptrdiff_t>(need));
    session.read_buf.erase(session.read_buf.begin(),
                           session.read_buf.begin() + static_cast<std::ptrdiff_t>(need));

    dispatch_control_rpc(session, type, payload);
    return true;
}

void HeadServer::dispatch_control_rpc(ClientSession& session,
                                      MsgType type,
                                      const std::vector<uint8_t>& payload) {
    if (type == MsgType::PING) {
        queue_response(session, MsgType::PONG, {});
        return;
    }

    if (!metadata_.is_available()) {
        queue_error(session, MsgType::METADATA_UNAVAILABLE, ErrorCode::MetadataUnavailable,
                    "shared metadata store unavailable");
        return;
    }

    switch (type) {
        case MsgType::REGISTER_NODE: {
            RegisterNodeRequest req;
            if (!decode(payload.data(), payload.size(), req) || req.node_id.empty() || req.port == 0) {
                queue_error(session, MsgType::ERROR_RESP, ErrorCode::InvalidMetadata,
                            "invalid REGISTER_NODE request");
                return;
            }
            metadata_.register_chunk_server(NodeEndpoint{req.node_id, req.host, req.port});
            RegisterNodeResponse ack{true, req.node_id};
            queue_response(session, MsgType::REGISTER_NODE_ACK, encode(ack));
            return;
        }

        case MsgType::REGISTER_UPLOAD: {
            RegisterUploadRequest req;
            if (!decode(payload.data(), payload.size(), req)) {
                queue_error(session, MsgType::ERROR_RESP, ErrorCode::InvalidFrame,
                            "invalid REGISTER_UPLOAD payload");
                return;
            }
            if (req.chunk_size_bytes != config_.chunk_size_bytes) {
                queue_error(session, MsgType::ERROR_RESP, ErrorCode::InvalidMetadata,
                            "chunk_size_bytes must equal server configured size " +
                                std::to_string(config_.chunk_size_bytes));
                return;
            }
            const auto res = metadata_.register_upload(req, config_.head_id);
            if (!res.ok) {
                const MsgType err_type = res.is_filename_conflict
                    ? MsgType::FILE_ALREADY_EXISTS
                    : MsgType::ERROR_RESP;
                queue_error(session, err_type, res.error_code, res.error_message);
                return;
            }
            queue_response(session, MsgType::REGISTER_UPLOAD_ACK, encode(res.response));
            return;
        }

        case MsgType::REGISTER_MANIFEST_PART: {
            RegisterManifestPartRequest req;
            if (!decode(payload.data(), payload.size(), req)) {
                queue_error(session, MsgType::ERROR_RESP, ErrorCode::InvalidFrame,
                            "invalid REGISTER_MANIFEST_PART payload");
                return;
            }
            const auto res = metadata_.register_manifest_part(req);
            if (!res.ok) {
                queue_error(session, MsgType::ERROR_RESP, res.error_code, res.error_message);
                return;
            }
            queue_response(session, MsgType::REGISTER_MANIFEST_PART_ACK, encode(res.response));
            return;
        }

        case MsgType::FINALIZE_MANIFEST: {
            FinalizeManifestRequest req;
            if (!decode(payload.data(), payload.size(), req)) {
                queue_error(session, MsgType::ERROR_RESP, ErrorCode::InvalidFrame,
                            "invalid FINALIZE_MANIFEST payload");
                return;
            }
            const auto res = metadata_.finalize_manifest(req.file_hash);
            if (!res.ok) {
                queue_error(session, MsgType::ERROR_RESP, res.error_code, res.error_message);
                return;
            }
            queue_response(session, MsgType::FINALIZE_MANIFEST_ACK, encode(res.response));
            return;
        }

        case MsgType::GET_UPLOAD_STATUS: {
            GetUploadStatusRequest req;
            if (!decode(payload.data(), payload.size(), req)) {
                queue_error(session, MsgType::ERROR_RESP, ErrorCode::InvalidFrame,
                            "invalid GET_UPLOAD_STATUS payload");
                return;
            }
            const auto status = metadata_.get_upload_status(req.file_hash);
            if (!status.has_value()) {
                queue_error(session, MsgType::ERROR_RESP, ErrorCode::NotFound,
                            "upload content record not found");
                return;
            }
            queue_response(session, MsgType::UPLOAD_STATUS_RESP, encode(*status));
            return;
        }

        case MsgType::COMPLETE_UPLOAD: {
            CompleteUploadRequest req;
            if (!decode(payload.data(), payload.size(), req)) {
                queue_error(session, MsgType::ERROR_RESP, ErrorCode::InvalidFrame,
                            "invalid COMPLETE_UPLOAD payload");
                return;
            }
            const auto begin_res = metadata_.begin_verification(
                req.file_hash, config_.head_id, config_.verification_lease);
            if (begin_res.status == dfg::metadata::BeginVerificationStatus::NotFound) {
                queue_error(session, MsgType::ERROR_RESP, ErrorCode::NotFound, begin_res.message);
                return;
            }
            if (begin_res.status == dfg::metadata::BeginVerificationStatus::NotReady) {
                queue_error(session, MsgType::ERROR_RESP, ErrorCode::ManifestIncomplete, begin_res.message);
                return;
            }
            if (begin_res.status == dfg::metadata::BeginVerificationStatus::Started) {
                bool enqueued = false;
                {
                    std::lock_guard<std::mutex> lock(verify_mutex_);
                    if (verify_queue_.size() < config_.max_verify_queue) {
                        verify_queue_.push_back(req.file_hash);
                        enqueued = true;
                    }
                }
                if (enqueued) {
                    verify_cv_.notify_one();
                } else {
                    queue_error(session, MsgType::SERVER_BUSY, ErrorCode::ServerBusy,
                                "verification queue full");
                    return;
                }
            }
            CompleteUploadResponse ack{req.file_hash, begin_res.state};
            queue_response(session, MsgType::COMPLETE_UPLOAD_ACK, encode(ack));
            return;
        }

        case MsgType::GET_METADATA: {
            GetMetadataRequest req;
            if (!decode(payload.data(), payload.size(), req)) {
                queue_error(session, MsgType::ERROR_RESP, ErrorCode::InvalidFrame,
                            "invalid GET_METADATA payload");
                return;
            }
            const auto meta = metadata_.get_file_metadata(req.file_name);
            if (!meta.has_value()) {
                queue_error(session, MsgType::ERROR_RESP, ErrorCode::NotFound,
                            "committed file not found");
                return;
            }
            queue_response(session, MsgType::METADATA_RESP, encode(*meta));
            return;
        }

        case MsgType::LIST_FILES: {
            ListFilesRequest req;
            if (!decode(payload.data(), payload.size(), req)) {
                queue_error(session, MsgType::ERROR_RESP, ErrorCode::InvalidFrame,
                            "invalid LIST_FILES payload");
                return;
            }
            const auto list = metadata_.list_committed_files(req.limit, req.cursor);
            queue_response(session, MsgType::LIST_FILES_RESP, encode(list));
            return;
        }

        case MsgType::DELETE_FILE: {
            DeleteFileRequest req;
            if (!decode(payload.data(), payload.size(), req)) {
                queue_error(session, MsgType::ERROR_RESP, ErrorCode::InvalidFrame,
                            "invalid DELETE_FILE payload");
                return;
            }
            const auto del = metadata_.delete_filename(req.file_name);
            if (!del.found) {
                queue_error(session, MsgType::ERROR_RESP, ErrorCode::NotFound,
                            "file not found");
                return;
            }
            DeleteFileResponse resp{del.normalized_name, del.gc_eligible};
            queue_response(session, MsgType::DELETE_ACK, encode(resp));
            return;
        }

        default:
            queue_error(session, MsgType::ERROR_RESP, ErrorCode::InvalidFrame,
                        "unsupported control-plane message: " + msg_type_str(type));
            return;
    }
}

void HeadServer::upload_worker_loop() {
    while (true) {
        UploadTask task;
        {
            std::unique_lock<std::mutex> lock(upload_mutex_);
            upload_cv_.wait(lock, [this]() {
                return !upload_queue_.empty() || !running_.load();
            });
            if (upload_queue_.empty()) {
                return;
            }
            task = std::move(upload_queue_.front());
            upload_queue_.pop_front();
        }
        process_upload_task(std::move(task));
    }
}

void HeadServer::return_stream_to_epoll(dfg::net::TcpStream stream) {
    if (!running_.load() || !stream.is_valid()) {
        return;
    }
    {
        std::lock_guard<std::mutex> lock(return_mutex_);
        returned_streams_.push_back(std::move(stream));
    }
    signal_eventfd(wakeup_fd_);
}

void HeadServer::process_upload_task(UploadTask task) {
    const auto& prefix = task.prefix;
    const auto& plan = task.plan;

    // Idempotent retry of an already-accepted chunk: drain bytes without rewriting storage.
    if (plan.already_accepted) {
        if (!drain_socket_bytes(task.stream, prefix.chunk_size, config_.io_timeout_ms)) {
            return;
        }
        UploadAckResponse ack{
            prefix.file_hash,
            prefix.order_id,
            static_cast<uint32_t>(plan.accepted_replicas.size())
        };
        if (send_frame(task.stream, MsgType::UPLOAD_ACK, encode(ack), config_.io_timeout_ms)) {
            return_stream_to_epoll(std::move(task.stream));
        }
        return;
    }

    // Open connections to target replicas and send CHUNK_REPLICATION framing prefix.
    struct ReplicaConn {
        NodeEndpoint node;
        dfg::net::TcpStream stream;
        bool open_ok = false;
        bool verified = false;
    };

    std::vector<ReplicaConn> replicas;
    replicas.reserve(plan.target_replicas.size());

    const ChunkReplicationPrefix rep_prefix{
        prefix.file_hash,
        prefix.order_id,
        plan.expected_sha256,
        prefix.file_size,
        prefix.chunk_size
    };
    const auto rep_prefix_bytes = encode_prefix(rep_prefix);
    const auto rep_hdr_bytes = encode_header(make_header(
        MsgType::CHUNK_REPLICATION,
        CHUNK_REPLICATION_PREFIX_SIZE + prefix.chunk_size));

    std::vector<int> dst_fds;
    std::vector<std::size_t> dst_map;
    dst_fds.reserve(plan.target_replicas.size());
    dst_map.reserve(plan.target_replicas.size());

    for (std::size_t i = 0; i < plan.target_replicas.size(); ++i) {
        ReplicaConn rc;
        rc.node = plan.target_replicas[i];
        try {
            rc.stream = dfg::net::TcpConnector::connect(rc.node.host, rc.node.port, 5000);
            if (rc.stream.send_all(rep_hdr_bytes.data(), rep_hdr_bytes.size(), config_.io_timeout_ms) &&
                rc.stream.send_all(rep_prefix_bytes.data(), rep_prefix_bytes.size(), config_.io_timeout_ms)) {
                rc.open_ok = true;
                dst_fds.push_back(rc.stream.fd());
                dst_map.push_back(i);
            }
        } catch (const std::exception&) {
            rc.open_ok = false;
        }
        replicas.push_back(std::move(rc));
    }

    if (dst_fds.empty()) {
        send_upload_error(task.stream, MsgType::ERROR_RESP, ErrorCode::ReplicaFailure,
                          "failed to connect to any target chunk server", 2000);
        return;
    }

    // Zero-copy kernel pipe forwarding (splice() + tee()) to all reachable replicas.
    const auto fanout = dfg::net::splice_to_replicas(
        task.stream.fd(), dst_fds, prefix.chunk_size, config_.io_timeout_ms);

    if (!fanout.source_ok) {
        send_upload_error(task.stream, MsgType::ERROR_RESP, ErrorCode::SizeMismatch,
                          "client chunk stream interrupted or truncated", 2000);
        return;
    }

    // Await durable verification acknowledgments from every replica that received all bytes.
    std::vector<NodeEndpoint> verified_sources = plan.accepted_replicas;
    for (std::size_t j = 0; j < dst_map.size(); ++j) {
        if (!fanout.replica_ok[j]) {
            continue;
        }
        auto& rc = replicas[dst_map[j]];
        MessageHeader ack_hdr{};
        std::vector<uint8_t> ack_payload;
        if (!recv_frame(rc.stream, ack_hdr, ack_payload, MAX_CONTROL_PAYLOAD_LEN, config_.io_timeout_ms)) {
            continue;
        }
        const auto ack_type = static_cast<MsgType>(ack_hdr.msg_type);
        if (ack_type != MsgType::CHUNK_ACCEPTED && ack_type != MsgType::CHUNK_ALREADY_PRESENT) {
            continue;
        }
        ChunkAckPayload ack;
        if (!decode(ack_payload.data(), ack_payload.size(), ack) ||
            ack.file_hash != prefix.file_hash ||
            ack.chunk_index != prefix.order_id ||
            ack.verified_sha256 != plan.expected_sha256) {
            continue;
        }
        rc.verified = true;
        verified_sources.push_back(rc.node);
    }

    // Peer-to-peer repair for failed replicas if at least one verified copy exists.
    if (!verified_sources.empty()) {
        const NodeEndpoint& source = verified_sources.front();
        for (auto& rc : replicas) {
            if (rc.verified) {
                continue;
            }
            if (try_repair_replica(rc.node,
                                   source,
                                   prefix.file_hash,
                                   prefix.order_id,
                                   plan.expected_sha256,
                                   plan.expected_size,
                                   config_.io_timeout_ms)) {
                rc.verified = true;
            }
        }
    }

    // Authoritative metadata commit BEFORE sending UPLOAD_ACK to client.
    bool chunk_accepted = false;
    uint32_t accepted_count = static_cast<uint32_t>(plan.accepted_replicas.size());
    for (const auto& rc : replicas) {
        if (!rc.verified) {
            continue;
        }
        const auto rec_res = metadata_.record_replica_accepted(
            prefix.file_hash, prefix.order_id, rc.node.node_id, config_.replication_factor);
        if (rec_res.ok) {
            chunk_accepted = rec_res.chunk_accepted;
            accepted_count = rec_res.accepted_replica_count;
        }
    }

    if (!chunk_accepted) {
        send_upload_error(task.stream, MsgType::ERROR_RESP, ErrorCode::ReplicaFailure,
                          "failed to achieve required durable replica count", config_.io_timeout_ms);
        return_stream_to_epoll(std::move(task.stream));
        return;
    }

    UploadAckResponse ack{prefix.file_hash, prefix.order_id, accepted_count};
    if (send_frame(task.stream, MsgType::UPLOAD_ACK, encode(ack), config_.io_timeout_ms)) {
        return_stream_to_epoll(std::move(task.stream));
    }
}

void HeadServer::verify_worker_loop() {
    while (true) {
        Sha512Digest file_hash{};
        {
            std::unique_lock<std::mutex> lock(verify_mutex_);
            verify_cv_.wait(lock, [this]() {
                return !verify_queue_.empty() || !running_.load();
            });
            if (verify_queue_.empty()) {
                return;
            }
            file_hash = verify_queue_.front();
            verify_queue_.pop_front();
        }
        process_verification(file_hash);
    }
}

void HeadServer::process_verification(const Sha512Digest& file_hash) {
    const auto plan_opt = metadata_.get_verification_plan(file_hash);
    if (!plan_opt.has_value()) {
        metadata_.mark_verification_failed(file_hash, config_.head_id, "verification plan missing");
        return;
    }
    const auto& plan = *plan_opt;

    std::string last_error;
    bool verified = false;
    constexpr int kMaxVerifyAttempts = 2;

    for (int attempt = 0; attempt < kMaxVerifyAttempts && !verified; ++attempt) {
        dfg::crypto::IncrementalHasher file_sha512(dfg::crypto::HashAlgorithm::Sha512);
        uint64_t total_bytes = 0;
        bool ok = true;

        for (const auto& chunk : plan.chunks) {
            uint64_t chunk_bytes = 0;
            if (!fetch_and_verify_chunk(chunk,
                                        file_hash,
                                        static_cast<std::size_t>(attempt),
                                        file_sha512,
                                        chunk_bytes,
                                        config_.io_timeout_ms,
                                        last_error)) {
                ok = false;
                break;
            }
            total_bytes += chunk_bytes;
        }

        if (!ok) {
            continue;
        }

        if (total_bytes != plan.file_size_bytes) {
            last_error = "reconstructed file size mismatch";
            break;
        }

        const auto digest = file_sha512.finalize();
        if (digest.size() != file_hash.size() ||
            std::memcmp(digest.data(), file_hash.data(), file_hash.size()) != 0) {
            last_error = "whole-file SHA-512 mismatch";
            break;
        }

        verified = true;
    }

    if (verified) {
        (void)metadata_.commit_verified_content(file_hash, config_.head_id);
    } else {
        (void)metadata_.mark_verification_failed(file_hash, config_.head_id, last_error);
    }
}

int run_head_server(int port) {
    try {
        dfg::metadata::InMemoryMetadataStore metadata;
        HeadServerConfig cfg;
        cfg.port = static_cast<uint16_t>(port);
        HeadServer server(std::move(cfg), metadata);
        server.start();
        std::cerr << "[HeadServer] listening on port " << server.port() << "\n";
        server.wait();
        return 0;
    } catch (const std::exception& e) {
        std::cerr << "[HeadServer] fatal: " << e.what() << "\n";
        return -1;
    }
}

} // namespace dfg::head_server
