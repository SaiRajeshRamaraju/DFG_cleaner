#include "network/transport/tcp_transport.hpp"

#include <cerrno>
#include <chrono>
#include <poll.h>
#include <stdexcept>
#include <system_error>

namespace dfg::net {
namespace {

// Outcome of checking whether a non-blocking connect socket is ready.
enum class ConnectPollStatus {
    Pending,
    Ready,
    Failed
};

// Polls fd for POLLOUT up to timeout_ms and validates SO_ERROR (plus
// getpeername on POLLERR/POLLHUP). Sets out_err on Pending timeout or Failed.
ConnectPollStatus poll_connect_ready(int fd, int timeout_ms,
                                     int& out_err) noexcept {
    out_err = 0;
    short revents = 0;
    if (!detail::wait_single_fd(fd, POLLOUT, timeout_ms, &revents)) {
        out_err = ETIMEDOUT;
        return ConnectPollStatus::Pending;
    }
    int so_error = 0;
    socklen_t err_len = sizeof(so_error);
    if (::getsockopt(fd, SOL_SOCKET, SO_ERROR, &so_error, &err_len) < 0) {
        out_err = errno;
        return ConnectPollStatus::Failed;
    }
    if (so_error != 0) {
        out_err = so_error;
        return ConnectPollStatus::Failed;
    }
    if ((revents & (POLLERR | POLLHUP)) != 0) {
        sockaddr_storage peer{};
        socklen_t peer_len = sizeof(peer);
        if (::getpeername(fd, reinterpret_cast<sockaddr*>(&peer), &peer_len) <
            0) {
            out_err = (errno == ENOTCONN) ? ECONNREFUSED : errno;
            return ConnectPollStatus::Failed;
        }
    }
    return ConnectPollStatus::Ready;
}

} // namespace

// --- TcpListener ---

void TcpListener::bind_and_listen(const std::string& host, std::uint16_t port,
                                  int backlog) {
    stop();
    const auto addresses = detail::resolve_tcp_addresses(host, port, true);
    int last_errno = EADDRNOTAVAIL;

    for (const addrinfo* rp = addresses.get(); rp != nullptr;
         rp = rp->ai_next) {
        const int fd = detail::create_raw_tcp_socket(
            rp->ai_family, rp->ai_protocol, true, true);
        if (fd < 0) {
            last_errno = errno;
            continue;
        }
        Socket candidate(fd);
        candidate.set_reuseaddr(true);
        if (::bind(candidate.fd(), rp->ai_addr, rp->ai_addrlen) < 0 ||
            ::listen(candidate.fd(), backlog) < 0) {
            last_errno = errno;
            continue;
        }
        socket_ = std::move(candidate);
        return;
    }
    throw std::system_error(last_errno, std::system_category(),
                            "TcpListener::bind_and_listen failed on " +
                                (host.empty() ? std::string("0.0.0.0") : host) +
                                ":" + std::to_string(port));
}

std::optional<TcpStream> TcpListener::accept() {
    if (!socket_.is_valid())
        throw std::system_error(EBADF, std::system_category(),
                                "TcpListener::accept: not listening");

    sockaddr_storage peer_addr{};
    socklen_t peer_len = sizeof(peer_addr);
    int client_fd = -1;
    while (true) {
        peer_len = sizeof(peer_addr);
        client_fd =
            ::accept4(socket_.fd(), reinterpret_cast<sockaddr*>(&peer_addr),
                      &peer_len, SOCK_NONBLOCK | SOCK_CLOEXEC);
        if (client_fd >= 0)
            break;
        if (errno == EINTR)
            continue;
        if (errno == EAGAIN || errno == EWOULDBLOCK)
            return std::nullopt;
        throw std::system_error(errno, std::system_category(),
                                "TcpListener::accept: accept4 failed");
    }
    return TcpStream(Socket(client_fd), peer_addr, peer_len);
}

void TcpListener::stop() noexcept {
    socket_.reset();
}

std::uint16_t TcpListener::local_port() const {
    if (!socket_.is_valid())
        throw std::system_error(EBADF, std::system_category(),
                                "TcpListener::local_port: not listening");
    sockaddr_storage addr{};
    socklen_t len = sizeof(addr);
    if (::getsockname(socket_.fd(), reinterpret_cast<sockaddr*>(&addr), &len) <
        0) {
        throw std::system_error(errno, std::system_category(),
                                "TcpListener::local_port failed");
    }
    return detail::extract_port(addr, len);
}

// --- TcpConnector ---

TcpConnector::TcpConnector(TcpConnector&& other) noexcept
    : socket_(std::move(other.socket_)), peer_addr_(other.peer_addr_),
      peer_addr_len_(std::exchange(other.peer_addr_len_, 0)),
      state_(std::exchange(other.state_, State::Disconnected)) {
    other.peer_addr_ = {};
}

TcpConnector& TcpConnector::operator=(TcpConnector&& other) noexcept {
    if (this != &other) {
        socket_ = std::move(other.socket_);
        peer_addr_ = other.peer_addr_;
        peer_addr_len_ = std::exchange(other.peer_addr_len_, 0);
        state_ = std::exchange(other.state_, State::Disconnected);
        other.peer_addr_ = {};
    }
    return *this;
}

TcpStream TcpConnector::connect(const std::string& host, std::uint16_t port,
                                int timeout_ms) {
    if (host.empty())
        throw std::invalid_argument(
            "TcpConnector::connect: host must not be empty");
    const auto addresses = detail::resolve_tcp_addresses(host, port, false);
    int last_errno = ECONNREFUSED;

    using Clock = std::chrono::steady_clock;
    const bool has_deadline = timeout_ms > 0;
    const auto deadline =
        has_deadline ? (Clock::now() + std::chrono::milliseconds(timeout_ms))
                     : Clock::time_point{};

    for (const addrinfo* rp = addresses.get(); rp != nullptr;
         rp = rp->ai_next) {
        const int fd = detail::create_raw_tcp_socket(
            rp->ai_family, rp->ai_protocol, true, true);
        if (fd < 0) {
            last_errno = errno;
            continue;
        }
        Socket candidate(fd);
        sockaddr_storage peer_storage{};
        socklen_t peer_len = 0;
        detail::copy_sockaddr(rp->ai_addr, rp->ai_addrlen, peer_storage,
                              peer_len);

        if (::connect(candidate.fd(), rp->ai_addr, rp->ai_addrlen) == 0) {
            return TcpStream(std::move(candidate), peer_storage, peer_len);
        }
        if (errno == EINPROGRESS || errno == EINTR) {
            int rem_ms = timeout_ms;
            if (has_deadline) {
                const auto rem =
                    std::chrono::duration_cast<std::chrono::milliseconds>(
                        deadline - Clock::now());
                if (rem.count() <= 0) {
                    last_errno = ETIMEDOUT;
                    break;
                }
                rem_ms = static_cast<int>(rem.count());
            }
            int poll_err = 0;
            if (poll_connect_ready(candidate.fd(), rem_ms, poll_err) ==
                ConnectPollStatus::Ready) {
                return TcpStream(std::move(candidate), peer_storage, peer_len);
            }
            last_errno = (poll_err != 0) ? poll_err : ETIMEDOUT;
            continue;
        }
        last_errno = errno;
    }
    throw std::system_error(last_errno, std::system_category(),
                            "TcpConnector::connect failed to " + host + ":" +
                                std::to_string(port));
}

bool TcpConnector::start_connect(const std::string& host, std::uint16_t port) {
    if (host.empty())
        throw std::invalid_argument(
            "TcpConnector::start_connect: host must not be empty");
    close();
    const auto addresses = detail::resolve_tcp_addresses(host, port, false);
    int last_errno = ECONNREFUSED;

    for (const addrinfo* rp = addresses.get(); rp != nullptr;
         rp = rp->ai_next) {
        const int fd = detail::create_raw_tcp_socket(
            rp->ai_family, rp->ai_protocol, true, true);
        if (fd < 0) {
            last_errno = errno;
            continue;
        }
        Socket candidate(fd);
        if (::connect(candidate.fd(), rp->ai_addr, rp->ai_addrlen) == 0) {
            socket_ = std::move(candidate);
            detail::copy_sockaddr(rp->ai_addr, rp->ai_addrlen, peer_addr_,
                                  peer_addr_len_);
            state_ = State::Connected;
            return true;
        }
        if (errno == EINPROGRESS || errno == EINTR) {
            socket_ = std::move(candidate);
            detail::copy_sockaddr(rp->ai_addr, rp->ai_addrlen, peer_addr_,
                                  peer_addr_len_);
            state_ = State::Connecting;
            return false;
        }
        last_errno = errno;
    }
    throw std::system_error(last_errno, std::system_category(),
                            "TcpConnector::start_connect failed to " + host +
                                ":" + std::to_string(port));
}

std::optional<TcpStream> TcpConnector::finish_connect() {
    if (state_ == State::Disconnected) {
        throw std::system_error(ENOTCONN, std::system_category(),
                                "TcpConnector::finish_connect: disconnected");
    }
    if (state_ == State::Connected)
        return take_stream();

    int err = 0;
    const auto status = poll_connect_ready(socket_.fd(), 0, err);
    if (status == ConnectPollStatus::Pending)
        return std::nullopt;
    if (status == ConnectPollStatus::Failed) {
        close();
        throw std::system_error(err, std::system_category(),
                                "TcpConnector::finish_connect failed");
    }
    state_ = State::Connected;
    return take_stream();
}

TcpStream TcpConnector::take_stream() {
    if (state_ != State::Connected || !socket_.is_valid()) {
        throw std::system_error(ENOTCONN, std::system_category(),
                                "TcpConnector::take_stream: not connected");
    }
    TcpStream stream(std::move(socket_), peer_addr_, peer_addr_len_);
    peer_addr_ = {};
    peer_addr_len_ = 0;
    state_ = State::Disconnected;
    return stream;
}

void TcpConnector::close() noexcept {
    socket_.reset();
    peer_addr_ = {};
    peer_addr_len_ = 0;
    state_ = State::Disconnected;
}

} // namespace dfg::net
