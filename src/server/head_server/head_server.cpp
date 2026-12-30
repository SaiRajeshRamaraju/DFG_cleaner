#include "server/head_server/head_server.hpp"

#include "network/rpc/rpc_codec.hpp"
#include "network/rpc/rpc_frame.hpp"
#include "server/head_server/workers/file_verifier.hpp"

#include <algorithm>
#include <cerrno>
#include <limits>
#include <sys/epoll.h>
#include <sys/eventfd.h>
#include <unistd.h>

namespace dfg::head_server {
namespace {

using namespace dfg::protocol;

constexpr int kMaxEpollEvents = 1024;
constexpr std::size_t kReadScratchSize = 65536;

// Writes 1 to eventfd fd to wake epoll_wait; no-op if fd < 0.
void signal_eventfd(int fd) noexcept {
    if (fd < 0)
        return;
    const uint64_t one = 1;
    const ssize_t ignored = ::write(fd, &one, sizeof(one));
    (void)ignored;
}

// Reads all pending counter values from non-blocking eventfd fd.
void drain_eventfd(int fd) noexcept {
    uint64_t val = 0;
    while (::read(fd, &val, sizeof(val)) > 0) {
    }
}

// Extracts the subset of HeadServerConfig needed by ControlRpcHandler.
ControlRpcConfig make_rpc_config(const HeadServerConfig& cfg) {
    return ControlRpcConfig{cfg.head_id,
                            cfg.chunk_size_bytes,
                            cfg.small_chunk_size,
                            cfg.large_chunk_size,
                            cfg.large_file_threshold,
                            cfg.manifest_batch_size,
                            cfg.max_parallel_connections,
                            cfg.max_chunk_size,
                            cfg.verification_lease,
                            cfg.heartbeat_interval_ms};
}

} // namespace

HeadServer::HeadServer(HeadServerConfig config,
                       dfg::metadata::IMetadataStore& metadata)
    : config_(std::move(config)), metadata_(metadata),
      rpc_handler_(
          make_rpc_config(config_), metadata_,
          [this](const Sha512Digest& fh) { return enqueue_verification(fh); }) {
    metadata_.set_node_heartbeat_timeout(config_.node_heartbeat_timeout);
}

HeadServer::~HeadServer() {
    stop();
    wait();
}

void HeadServer::start() {
    if (running_.exchange(true))
        return;
    epoll_fd_ = ::epoll_create1(EPOLL_CLOEXEC);
    if (epoll_fd_ < 0) {
        running_.store(false);
        throw std::system_error(errno, std::system_category(),
                                "HeadServer: epoll_create1 failed");
    }
    wakeup_fd_ = ::eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
    if (wakeup_fd_ < 0) {
        ::close(epoll_fd_);
        epoll_fd_ = -1;
        running_.store(false);
        throw std::system_error(errno, std::system_category(),
                                "HeadServer: eventfd failed");
    }

    try {
        listener_.bind_and_listen(config_.bind_host, config_.port);
        bound_port_ = listener_.local_port();
        epoll_event listen_ev{EPOLLIN, {.fd = listener_.fd()}};
        if (::epoll_ctl(epoll_fd_, EPOLL_CTL_ADD, listener_.fd(), &listen_ev) <
            0) {
            throw std::system_error(
                errno, std::system_category(),
                "HeadServer: epoll_ctl add listener failed");
        }
        epoll_event wake_ev{EPOLLIN, {.fd = wakeup_fd_}};
        if (::epoll_ctl(epoll_fd_, EPOLL_CTL_ADD, wakeup_fd_, &wake_ev) < 0) {
            throw std::system_error(errno, std::system_category(),
                                    "HeadServer: epoll_ctl add wakeup failed");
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

    const std::size_t n_upload =
        std::max<std::size_t>(1, config_.upload_workers);
    for (std::size_t i = 0; i < n_upload; ++i)
        upload_workers_.emplace_back(&HeadServer::upload_worker_loop, this);
    const std::size_t n_verify =
        std::max<std::size_t>(1, config_.verify_workers);
    for (std::size_t i = 0; i < n_verify; ++i)
        verify_workers_.emplace_back(&HeadServer::verify_worker_loop, this);
    event_thread_ = std::thread(&HeadServer::event_loop, this);
}

void HeadServer::stop() noexcept {
    if (!running_.exchange(false))
        return;
    signal_eventfd(wakeup_fd_);
    upload_cv_.notify_all();
    verify_cv_.notify_all();
}

void HeadServer::wait() {
    if (event_thread_.joinable())
        event_thread_.join();
    listener_.stop();
    for (auto& w : upload_workers_)
        if (w.joinable())
            w.join();
    for (auto& w : verify_workers_)
        if (w.joinable())
            w.join();
    upload_workers_.clear();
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

bool HeadServer::enqueue_verification(const Sha512Digest& file_hash) {
    bool enqueued = false;
    {
        std::lock_guard<std::mutex> lock(verify_mutex_);
        if (verify_queue_.size() < config_.max_verify_queue) {
            verify_queue_.push_back(file_hash);
            enqueued = true;
        }
    }
    if (enqueued)
        verify_cv_.notify_one();
    return enqueued;
}

void HeadServer::event_loop() {
    std::vector<epoll_event> events(kMaxEpollEvents);
    while (running_.load()) {
        const int nfds =
            ::epoll_wait(epoll_fd_, events.data(), kMaxEpollEvents, -1);
        if (nfds < 0) {
            if (errno == EINTR)
                continue;
            break;
        }
        for (int i = 0; i < nfds; ++i) {
            const int active_fd = events[i].data.fd;
            const uint32_t ev = events[i].events;
            if (active_fd == wakeup_fd_) {
                drain_eventfd(wakeup_fd_);
                if (!running_.load())
                    return;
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
            if ((ev & EPOLLIN) != 0)
                handle_readable(active_fd);
            if ((ev & EPOLLOUT) != 0 && sessions_.count(active_fd) != 0)
                handle_writable(active_fd);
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
        if (!accepted.has_value())
            break;
        const int cfd = accepted->fd();
        epoll_event ev{EPOLLIN, {.fd = cfd}};
        if (::epoll_ctl(epoll_fd_, EPOLL_CTL_ADD, cfd, &ev) < 0)
            continue;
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
        if (!stream.is_valid())
            continue;
        const int fd = stream.fd();
        epoll_event ev{EPOLLIN, {.fd = fd}};
        if (::epoll_ctl(epoll_fd_, EPOLL_CTL_ADD, fd, &ev) < 0)
            continue;
        ClientSession session;
        session.stream = std::move(stream);
        sessions_.emplace(fd, std::move(session));
    }
}

void HeadServer::close_session(int fd) {
    ::epoll_ctl(epoll_fd_, EPOLL_CTL_DEL, fd, nullptr);
    sessions_.erase(fd);
}

void HeadServer::update_epoll_events(int fd, bool want_write,
                                     bool close_after) {
    epoll_event ev{};
    ev.events = (close_after ? 0U : static_cast<uint32_t>(EPOLLIN)) |
                (want_write ? static_cast<uint32_t>(EPOLLOUT) : 0U);
    ev.data.fd = fd;
    ::epoll_ctl(epoll_fd_, EPOLL_CTL_MOD, fd, &ev);
}

void HeadServer::queue_response(ClientSession& session, MsgType type,
                                const std::vector<uint8_t>& payload,
                                bool close_after) {
    constexpr std::size_t kMaxWriteBuf =
        MAX_CONTROL_PAYLOAD_LEN + RPC_HEADER_SIZE;
    if (!close_after &&
        session.write_buf.size() + RPC_HEADER_SIZE + payload.size() >
            kMaxWriteBuf) {
        session.close_after_write = true;
        update_epoll_events(session.stream.fd(), true, true);
        return;
    }
    const auto hdr =
        encode_header(make_header(type, static_cast<uint64_t>(payload.size())));
    session.write_buf.insert(session.write_buf.end(), hdr.begin(), hdr.end());
    if (!payload.empty())
        session.write_buf.insert(session.write_buf.end(), payload.begin(),
                                 payload.end());
    if (close_after)
        session.close_after_write = true;
    update_epoll_events(session.stream.fd(), true, session.close_after_write);
}

void HeadServer::queue_error(ClientSession& session, MsgType err_type,
                             ErrorCode code, const std::string& message,
                             bool close_after) {
    queue_response(session, err_type, encode(ErrorPayload{code, message}),
                   close_after);
}

void HeadServer::handle_writable(int fd) {
    auto it = sessions_.find(fd);
    if (it == sessions_.end())
        return;
    ClientSession& session = it->second;
    while (session.write_offset < session.write_buf.size()) {
        const std::size_t rem = session.write_buf.size() - session.write_offset;
        try {
            const auto sent = session.stream.send(
                session.write_buf.data() + session.write_offset, rem);
            if (!sent.has_value())
                return;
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
    if (it == sessions_.end())
        return;
    ClientSession& session = it->second;
    while (true) {
        if (session.close_after_write)
            return;
        std::size_t want = 0;
        if (session.read_buf.size() < RPC_HEADER_SIZE) {
            want = RPC_HEADER_SIZE - session.read_buf.size();
        } else {
            MessageHeader hdr{};
            if (!decode_header(session.read_buf.data(), session.read_buf.size(),
                               hdr) ||
                !validate_header(hdr)) {
                session.read_buf.clear();
                queue_error(session, MsgType::ERROR_RESP,
                            ErrorCode::InvalidFrame, "invalid RPC header",
                            true);
                handle_writable(fd);
                return;
            }
            const bool is_upload =
                (static_cast<MsgType>(hdr.msg_type) == MsgType::UPLOAD_CHUNK);
            const uint64_t max_upload_len =
                (config_.max_chunk_size > std::numeric_limits<uint64_t>::max() -
                                              UPLOAD_CHUNK_PREFIX_SIZE)
                    ? std::numeric_limits<uint64_t>::max()
                    : (UPLOAD_CHUNK_PREFIX_SIZE + config_.max_chunk_size);
            const uint64_t max_len =
                is_upload ? max_upload_len : MAX_CONTROL_PAYLOAD_LEN;
            if ((is_upload && hdr.payload_len < UPLOAD_CHUNK_PREFIX_SIZE) ||
                hdr.payload_len > max_len) {
                session.read_buf.clear();
                queue_error(session, MsgType::ERROR_RESP,
                            is_upload ? ErrorCode::SizeMismatch
                                      : ErrorCode::InvalidFrame,
                            "payload length out of bounds", true);
                handle_writable(fd);
                return;
            }
            const std::size_t target =
                RPC_HEADER_SIZE +
                (is_upload ? UPLOAD_CHUNK_PREFIX_SIZE
                           : static_cast<std::size_t>(hdr.payload_len));
            if (session.read_buf.size() < target)
                want = target - session.read_buf.size();
        }
        if (want > 0) {
            const std::size_t old_size = session.read_buf.size();
            const std::size_t chunk_want = std::min(want, kReadScratchSize);
            session.read_buf.resize(old_size + chunk_want);
            std::optional<std::size_t> recvd;
            try {
                recvd = session.stream.recv(session.read_buf.data() + old_size,
                                            chunk_want);
            } catch (const std::system_error&) {
                close_session(fd);
                return;
            }
            if (!recvd.has_value()) {
                session.read_buf.resize(old_size);
                return;
            }
            if (*recvd == 0) {
                close_session(fd);
                return;
            }
            session.read_buf.resize(old_size + *recvd);
            if (*recvd < chunk_want)
                return;
        }
        if (!process_session_buffer(fd, session))
            return;
        if (!session.write_buf.empty()) {
            handle_writable(fd);
            if (sessions_.count(fd) == 0)
                return;
        }
    }
}

bool HeadServer::process_session_buffer(int fd, ClientSession& session) {
    if (session.read_buf.size() < RPC_HEADER_SIZE)
        return true;
    MessageHeader hdr{};
    if (!decode_header(session.read_buf.data(), session.read_buf.size(), hdr) ||
        !validate_header(hdr)) {
        queue_error(session, MsgType::ERROR_RESP, ErrorCode::InvalidFrame,
                    "invalid RPC header", true);
        return true;
    }
    const auto type = static_cast<MsgType>(hdr.msg_type);
    if (type == MsgType::UPLOAD_CHUNK) {
        if (session.read_buf.size() <
            RPC_HEADER_SIZE + UPLOAD_CHUNK_PREFIX_SIZE)
            return true;
        UploadChunkPrefix prefix{};
        if (!decode_prefix(session.read_buf.data() + RPC_HEADER_SIZE,
                           UPLOAD_CHUNK_PREFIX_SIZE, prefix)) {
            queue_error(session, MsgType::ERROR_RESP, ErrorCode::InvalidFrame,
                        "invalid UPLOAD_CHUNK prefix", true);
            return true;
        }
        session.read_buf.clear();
        if (!metadata_.is_available()) {
            queue_error(session, MsgType::METADATA_UNAVAILABLE,
                        ErrorCode::MetadataUnavailable,
                        "metadata store unavailable", true);
            return true;
        }
        if (prefix.chunk_size > config_.max_chunk_size ||
            prefix.chunk_size > prefix.file_size ||
            prefix.chunk_size > std::numeric_limits<uint64_t>::max() -
                                    UPLOAD_CHUNK_PREFIX_SIZE ||
            hdr.payload_len != UPLOAD_CHUNK_PREFIX_SIZE + prefix.chunk_size) {
            queue_error(session, MsgType::ERROR_RESP, ErrorCode::SizeMismatch,
                        "declared chunk/file size mismatch", true);
            return true;
        }
        auto plan = metadata_.get_chunk_transfer_plan(
            prefix.file_hash, prefix.order_id, config_.replication_factor);
        if (!plan.ok) {
            queue_error(session,
                        plan.error_code == ErrorCode::MetadataUnavailable
                            ? MsgType::METADATA_UNAVAILABLE
                            : MsgType::ERROR_RESP,
                        plan.error_code, plan.error_message, true);
            return true;
        }
        if (prefix.file_size != plan.file_size_bytes ||
            prefix.chunk_size != plan.expected_size) {
            queue_error(session, MsgType::ERROR_RESP, ErrorCode::SizeMismatch,
                        "chunk metadata does not match registered manifest",
                        true);
            return true;
        }
        bool enqueued = false;
        {
            std::lock_guard<std::mutex> lock(upload_mutex_);
            if (upload_queue_.size() < config_.max_upload_queue) {
                ::epoll_ctl(epoll_fd_, EPOLL_CTL_DEL, fd, nullptr);
                upload_queue_.push_back(UploadTask{std::move(session.stream),
                                                   prefix, std::move(plan)});
                sessions_.erase(fd);
                enqueued = true;
            }
        }
        if (enqueued) {
            upload_cv_.notify_one();
            return false;
        }
        queue_error(session, MsgType::SERVER_BUSY, ErrorCode::ServerBusy,
                    "head server upload queue full", true);
        return true;
    }

    const std::size_t need =
        RPC_HEADER_SIZE + static_cast<std::size_t>(hdr.payload_len);
    if (session.read_buf.size() < need)
        return true;
    std::vector<uint8_t> payload(session.read_buf.begin() + RPC_HEADER_SIZE,
                                 session.read_buf.begin() +
                                     static_cast<std::ptrdiff_t>(need));
    session.read_buf.erase(session.read_buf.begin(),
                           session.read_buf.begin() +
                               static_cast<std::ptrdiff_t>(need));
    const auto resp = rpc_handler_.handle(type, payload);
    queue_response(session, resp.msg_type, resp.payload);
    return true;
}

void HeadServer::upload_worker_loop() {
    while (true) {
        UploadTask task;
        {
            std::unique_lock<std::mutex> lock(upload_mutex_);
            upload_cv_.wait(lock, [this]() {
                return !upload_queue_.empty() || !running_.load();
            });
            if (upload_queue_.empty())
                return;
            task = std::move(upload_queue_.front());
            upload_queue_.pop_front();
        }
        auto reusable = forward_chunk_upload(std::move(task), metadata_,
                                             config_.replication_factor,
                                             config_.io_timeout_ms);
        if (reusable.has_value())
            return_stream_to_epoll(std::move(*reusable));
    }
}

void HeadServer::return_stream_to_epoll(dfg::net::TcpStream stream) {
    if (!running_.load() || !stream.is_valid())
        return;
    {
        std::lock_guard<std::mutex> lock(return_mutex_);
        returned_streams_.push_back(std::move(stream));
    }
    signal_eventfd(wakeup_fd_);
}

void HeadServer::verify_worker_loop() {
    while (true) {
        Sha512Digest file_hash{};
        {
            std::unique_lock<std::mutex> lock(verify_mutex_);
            verify_cv_.wait(lock, [this]() {
                return !verify_queue_.empty() || !running_.load();
            });
            if (verify_queue_.empty())
                return;
            file_hash = verify_queue_.front();
            verify_queue_.pop_front();
        }
        verify_uploaded_file(file_hash, config_.head_id, metadata_,
                             config_.io_timeout_ms);
    }
}

} // namespace dfg::head_server
