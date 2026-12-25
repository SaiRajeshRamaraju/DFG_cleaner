#include "socket.hpp"

#include <algorithm>
#include <arpa/inet.h>
#include <cerrno>
#include <charconv>
#include <chrono>
#include <cstring>
#include <fcntl.h>
#include <limits>
#include <memory>
#include <netdb.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <stdexcept>
#include <sys/sendfile.h>
#include <system_error>
#include <unistd.h>

namespace dfg::net {
namespace {

class GaiErrorCategory final : public std::error_category {
public:
    const char* name() const noexcept override { return "getaddrinfo"; }
    std::string message(int ev) const override { return ::gai_strerror(ev); }
};

const std::error_category& gai_category() noexcept {
    static const GaiErrorCategory instance;
    return instance;
}

using UniqueAddrInfo = std::unique_ptr<addrinfo, decltype(&::freeaddrinfo)>;

UniqueAddrInfo resolve_tcp_addresses(const std::string& host,
                                     std::uint16_t port,
                                     bool passive) {
    addrinfo hints{};
    hints.ai_socktype = SOCK_STREAM;
    hints.ai_protocol = IPPROTO_TCP;
    hints.ai_flags = AI_NUMERICSERV | (passive ? AI_PASSIVE : 0);
    hints.ai_family = (passive && host.empty()) ? AF_INET : AF_UNSPEC;

    const char* node = host.empty() ? nullptr : host.c_str();
    const std::string service = std::to_string(port);

    addrinfo* raw_result = nullptr;
    const int rc = ::getaddrinfo(node, service.c_str(), &hints, &raw_result);
    if (rc != 0) {
        if (rc == EAI_SYSTEM) {
            throw std::system_error(errno, std::system_category(), "getaddrinfo failed");
        }
        throw std::system_error(rc, gai_category(), "getaddrinfo failed");
    }

    return UniqueAddrInfo(raw_result, &::freeaddrinfo);
}

int create_raw_tcp_socket(int domain,
                          int protocol,
                          bool nonblocking,
                          bool cloexec) noexcept {
    int type = SOCK_STREAM;
    if (nonblocking) type |= SOCK_NONBLOCK;
    if (cloexec) type |= SOCK_CLOEXEC;
    return ::socket(domain, type, protocol != 0 ? protocol : IPPROTO_TCP);
}

void set_bool_sockopt(int fd,
                      int level,
                      int optname,
                      bool enable,
                      const char* context) {
    if (fd < 0) {
        throw std::system_error(EBADF, std::system_category(), context);
    }
    const int value = enable ? 1 : 0;
    if (::setsockopt(fd, level, optname, &value, sizeof(value)) < 0) {
        throw std::system_error(errno, std::system_category(), context);
    }
}

void copy_sockaddr(const sockaddr* src,
                   socklen_t len,
                   sockaddr_storage& dst,
                   socklen_t& dst_len) noexcept {
    dst = {};
    dst_len = 0;
    if (src != nullptr && len > 0) {
        const auto bounded = static_cast<socklen_t>(
            std::min<std::size_t>(len, sizeof(sockaddr_storage)));
        std::memcpy(&dst, src, bounded);
        dst_len = bounded;
    }
}

std::uint16_t extract_port(const sockaddr_storage& addr, socklen_t len) noexcept {
    if (addr.ss_family == AF_INET && len >= static_cast<socklen_t>(sizeof(sockaddr_in))) {
        sockaddr_in sin{};
        std::memcpy(&sin, &addr, sizeof(sin));
        return ntohs(sin.sin_port);
    }
    if (addr.ss_family == AF_INET6 && len >= static_cast<socklen_t>(sizeof(sockaddr_in6))) {
        sockaddr_in6 sin6{};
        std::memcpy(&sin6, &addr, sizeof(sin6));
        return ntohs(sin6.sin6_port);
    }
    return 0;
}

void extract_endpoint(const sockaddr_storage& addr,
                      socklen_t len,
                      std::string& ip_out,
                      std::uint16_t& port_out) {
    ip_out.clear();
    port_out = 0;

    if (addr.ss_family == AF_INET && len >= static_cast<socklen_t>(sizeof(sockaddr_in))) {
        sockaddr_in sin{};
        std::memcpy(&sin, &addr, sizeof(sin));
        char buf[INET_ADDRSTRLEN]{};
        if (::inet_ntop(AF_INET, &sin.sin_addr, buf, sizeof(buf)) != nullptr) {
            ip_out = buf;
        }
        port_out = ntohs(sin.sin_port);
        return;
    }

    if (addr.ss_family == AF_INET6 && len >= static_cast<socklen_t>(sizeof(sockaddr_in6))) {
        sockaddr_in6 sin6{};
        std::memcpy(&sin6, &addr, sizeof(sin6));
        char buf[INET6_ADDRSTRLEN]{};
        if (::inet_ntop(AF_INET6, &sin6.sin6_addr, buf, sizeof(buf)) != nullptr) {
            ip_out = buf;
        }
        port_out = ntohs(sin6.sin6_port);
    }
}

bool wait_single_fd(int fd, short events, int timeout_ms, short* revents_out = nullptr) noexcept {
    using Clock = std::chrono::steady_clock;

    pollfd pfd{};
    pfd.fd = fd;
    pfd.events = events;

    const bool has_deadline = timeout_ms > 0;
    const auto deadline = has_deadline
        ? (Clock::now() + std::chrono::milliseconds(timeout_ms))
        : Clock::time_point{};

    while (true) {
        int wait_ms = timeout_ms;
        if (has_deadline) {
            const auto rem = std::chrono::duration_cast<std::chrono::milliseconds>(
                deadline - Clock::now());
            if (rem.count() <= 0) {
                return false;
            }
            wait_ms = static_cast<int>(rem.count());
        } else if (timeout_ms < 0) {
            wait_ms = -1;
        }

        const int rc = ::poll(&pfd, 1, wait_ms);
        if (rc < 0 && errno == EINTR) {
            if (timeout_ms == 0) {
                return false;
            }
            continue;
        }
        if (rc <= 0) {
            return false;
        }
        if (revents_out != nullptr) {
            *revents_out = pfd.revents;
        }
        return true;
    }
}

enum class ConnectPollStatus {
    Pending,
    Ready,
    Failed
};

ConnectPollStatus poll_connect_ready(int fd, int timeout_ms, int& out_err) noexcept {
    out_err = 0;
    short revents = 0;
    if (!wait_single_fd(fd, POLLOUT, timeout_ms, &revents)) {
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
        if (::getpeername(fd, reinterpret_cast<sockaddr*>(&peer), &peer_len) < 0) {
            out_err = (errno == ENOTCONN) ? ECONNREFUSED : errno;
            return ConnectPollStatus::Failed;
        }
    }

    return ConnectPollStatus::Ready;
}

void discard_pipe_bytes(int pipe_read_fd, std::size_t bytes) noexcept {
    char scratch[8192];
    while (bytes > 0) {
        const std::size_t to_read = std::min(bytes, sizeof(scratch));
        const ssize_t n = ::read(pipe_read_fd, scratch, to_read);
        if (n > 0) {
            bytes -= static_cast<std::size_t>(n);
        } else if (n < 0 && errno == EINTR) {
            continue;
        } else {
            break;
        }
    }
}

} // namespace

// --- Socket ---

Socket::~Socket() {
    reset();
}

Socket& Socket::operator=(Socket&& other) noexcept {
    if (this != &other) {
        reset(other.release());
    }
    return *this;
}

Socket Socket::create_tcp(int domain, bool nonblocking, bool cloexec) {
    const int fd = create_raw_tcp_socket(domain, IPPROTO_TCP, nonblocking, cloexec);
    if (fd < 0) {
        throw std::system_error(errno, std::system_category(), "Socket::create_tcp: socket failed");
    }
    return Socket(fd);
}

void Socket::reset(int new_fd) noexcept {
    if (fd_ >= 0 && fd_ != new_fd) {
        // Linux releases the descriptor even if close() returns EINTR.
        ::close(fd_);
    }
    fd_ = new_fd;
}

void Socket::set_nonblocking(bool enable) {
    if (!is_valid()) {
        throw std::system_error(EBADF, std::system_category(), "Socket::set_nonblocking: invalid socket");
    }
    const int flags = ::fcntl(fd_, F_GETFL, 0);
    if (flags < 0) {
        throw std::system_error(errno, std::system_category(), "Socket::set_nonblocking: fcntl(F_GETFL) failed");
    }
    const int updated = enable ? (flags | O_NONBLOCK) : (flags & ~O_NONBLOCK);
    if (::fcntl(fd_, F_SETFL, updated) < 0) {
        throw std::system_error(errno, std::system_category(), "Socket::set_nonblocking: fcntl(F_SETFL) failed");
    }
}

void Socket::set_reuseaddr(bool enable) {
    set_bool_sockopt(fd_, SOL_SOCKET, SO_REUSEADDR, enable, "Socket::set_reuseaddr failed");
}

void Socket::set_reuseport(bool enable) {
    set_bool_sockopt(fd_, SOL_SOCKET, SO_REUSEPORT, enable, "Socket::set_reuseport failed");
}

void Socket::set_nodelay(bool enable) {
    set_bool_sockopt(fd_, IPPROTO_TCP, TCP_NODELAY, enable, "Socket::set_nodelay failed");
}

int Socket::get_error() const {
    if (!is_valid()) {
        throw std::system_error(EBADF, std::system_category(), "Socket::get_error: invalid socket");
    }
    int err = 0;
    socklen_t len = sizeof(err);
    if (::getsockopt(fd_, SOL_SOCKET, SO_ERROR, &err, &len) < 0) {
        throw std::system_error(errno, std::system_category(), "Socket::get_error: getsockopt failed");
    }
    return err;
}

// --- PipePair ---

PipePair::~PipePair() {
    close();
}

PipePair::PipePair(PipePair&& other) noexcept
    : fds_{std::exchange(other.fds_[0], -1), std::exchange(other.fds_[1], -1)} {}

PipePair& PipePair::operator=(PipePair&& other) noexcept {
    if (this != &other) {
        close();
        fds_[0] = std::exchange(other.fds_[0], -1);
        fds_[1] = std::exchange(other.fds_[1], -1);
    }
    return *this;
}

PipePair PipePair::create(bool nonblocking, bool cloexec) {
    int flags = 0;
    if (nonblocking) flags |= O_NONBLOCK;
    if (cloexec) flags |= O_CLOEXEC;

    PipePair pair;
    if (::pipe2(pair.fds_, flags) < 0) {
        throw std::system_error(errno, std::system_category(), "PipePair::create: pipe2 failed");
    }
    return pair;
}

std::size_t PipePair::capacity() const {
    if (!is_valid()) {
        throw std::system_error(EBADF, std::system_category(), "PipePair::capacity: invalid pipe");
    }
    const int cap = ::fcntl(fds_[0], F_GETPIPE_SZ);
    if (cap <= 0) {
        throw std::system_error(errno, std::system_category(), "PipePair::capacity: fcntl(F_GETPIPE_SZ) failed");
    }
    return static_cast<std::size_t>(cap);
}

void PipePair::close() noexcept {
    if (fds_[0] >= 0) {
        ::close(fds_[0]);
        fds_[0] = -1;
    }
    if (fds_[1] >= 0) {
        ::close(fds_[1]);
        fds_[1] = -1;
    }
}

// --- TcpStream ---

TcpStream::TcpStream(Socket socket) : socket_(std::move(socket)) {
    if (socket_.is_valid()) {
        sockaddr_storage addr{};
        socklen_t len = sizeof(addr);
        if (::getpeername(socket_.fd(), reinterpret_cast<sockaddr*>(&addr), &len) == 0) {
            copy_sockaddr(reinterpret_cast<const sockaddr*>(&addr), len, peer_addr_, peer_addr_len_);
            extract_endpoint(peer_addr_, peer_addr_len_, peer_ip_, peer_port_);
        }
    }
}

TcpStream::TcpStream(Socket socket, const sockaddr_in& peer_addr)
    : socket_(std::move(socket)) {
    copy_sockaddr(reinterpret_cast<const sockaddr*>(&peer_addr),
                  static_cast<socklen_t>(sizeof(peer_addr)),
                  peer_addr_,
                  peer_addr_len_);
    extract_endpoint(peer_addr_, peer_addr_len_, peer_ip_, peer_port_);
}

TcpStream::TcpStream(Socket socket,
                     const sockaddr_storage& peer_addr,
                     socklen_t peer_addr_len)
    : socket_(std::move(socket)) {
    copy_sockaddr(reinterpret_cast<const sockaddr*>(&peer_addr),
                  peer_addr_len,
                  peer_addr_,
                  peer_addr_len_);
    extract_endpoint(peer_addr_, peer_addr_len_, peer_ip_, peer_port_);
}

TcpStream::TcpStream(TcpStream&& other) noexcept
    : socket_(std::move(other.socket_)),
      peer_addr_(other.peer_addr_),
      peer_addr_len_(std::exchange(other.peer_addr_len_, 0)),
      peer_ip_(std::move(other.peer_ip_)),
      peer_port_(std::exchange(other.peer_port_, 0)) {
    other.peer_addr_ = {};
}

TcpStream& TcpStream::operator=(TcpStream&& other) noexcept {
    if (this != &other) {
        socket_ = std::move(other.socket_);
        peer_addr_ = other.peer_addr_;
        peer_addr_len_ = std::exchange(other.peer_addr_len_, 0);
        peer_ip_ = std::move(other.peer_ip_);
        peer_port_ = std::exchange(other.peer_port_, 0);
        other.peer_addr_ = {};
    }
    return *this;
}

Socket TcpStream::take_socket() noexcept {
    peer_addr_ = {};
    peer_addr_len_ = 0;
    peer_ip_.clear();
    peer_port_ = 0;
    return std::move(socket_);
}

std::optional<std::size_t> TcpStream::send(const void* data, std::size_t size) {
    if (!socket_.is_valid()) {
        throw std::system_error(EBADF, std::system_category(), "TcpStream::send: invalid socket");
    }
    if (size == 0) {
        return std::size_t{0};
    }
    if (data == nullptr) {
        throw std::invalid_argument("TcpStream::send: null data pointer");
    }

    ssize_t n = -1;
    do {
        n = ::send(socket_.fd(), data, size, MSG_NOSIGNAL);
    } while (n < 0 && errno == EINTR);

    if (n < 0) {
        if (errno == EAGAIN || errno == EWOULDBLOCK) {
            return std::nullopt;
        }
        throw std::system_error(errno, std::system_category(), "TcpStream::send failed");
    }

    return static_cast<std::size_t>(n);
}

std::optional<std::size_t> TcpStream::recv(void* buffer, std::size_t size) {
    if (!socket_.is_valid()) {
        throw std::system_error(EBADF, std::system_category(), "TcpStream::recv: invalid socket");
    }
    if (size == 0) {
        return std::size_t{0};
    }
    if (buffer == nullptr) {
        throw std::invalid_argument("TcpStream::recv: null buffer pointer");
    }

    ssize_t n = -1;
    do {
        n = ::recv(socket_.fd(), buffer, size, 0);
    } while (n < 0 && errno == EINTR);

    if (n < 0) {
        if (errno == EAGAIN || errno == EWOULDBLOCK) {
            return std::nullopt;
        }
        throw std::system_error(errno, std::system_category(), "TcpStream::recv failed");
    }

    return static_cast<std::size_t>(n);
}

bool TcpStream::send_all(const void* data, std::size_t size, int progress_timeout_ms) {
    if (size == 0) {
        return true;
    }
    if (!socket_.is_valid() || data == nullptr) {
        return false;
    }

    const auto* ptr = static_cast<const uint8_t*>(data);
    std::size_t remaining = size;
    while (remaining > 0) {
        try {
            const auto sent = send(ptr, remaining);
            if (sent.has_value()) {
                if (*sent == 0) {
                    return false;
                }
                ptr += *sent;
                remaining -= *sent;
                continue;
            }
        } catch (const std::system_error&) {
            return false;
        }

        short revents = 0;
        if (!wait_single_fd(socket_.fd(), POLLOUT, progress_timeout_ms, &revents)) {
            return false;
        }
        if ((revents & POLLERR) != 0) {
            return false;
        }
    }
    return true;
}

bool TcpStream::recv_exact(void* buffer, std::size_t size, int progress_timeout_ms) {
    if (size == 0) {
        return true;
    }
    if (!socket_.is_valid() || buffer == nullptr) {
        return false;
    }

    auto* ptr = static_cast<uint8_t*>(buffer);
    std::size_t remaining = size;
    while (remaining > 0) {
        try {
            const auto recvd = recv(ptr, remaining);
            if (recvd.has_value()) {
                if (*recvd == 0) {
                    return false; // EOF before full read
                }
                ptr += *recvd;
                remaining -= *recvd;
                continue;
            }
        } catch (const std::system_error&) {
            return false;
        }

        if (!wait_single_fd(socket_.fd(), POLLIN, progress_timeout_ms)) {
            return false;
        }
    }
    return true;
}

void TcpStream::shutdown(int how) {
    if (!socket_.is_valid()) {
        return;
    }
    if (::shutdown(socket_.fd(), how) < 0 && errno != ENOTCONN) {
        throw std::system_error(errno, std::system_category(), "TcpStream::shutdown failed");
    }
}

void TcpStream::close() noexcept {
    socket_.reset();
    peer_addr_ = {};
    peer_addr_len_ = 0;
    peer_ip_.clear();
    peer_port_ = 0;
}

std::string TcpStream::peer_endpoint() const {
    if (peer_ip_.empty()) {
        return {};
    }
    if (peer_addr_.ss_family == AF_INET6) {
        return "[" + peer_ip_ + "]:" + std::to_string(peer_port_);
    }
    return peer_ip_ + ":" + std::to_string(peer_port_);
}

std::optional<sockaddr_in> TcpStream::peer_addr_v4() const noexcept {
    if (peer_addr_.ss_family != AF_INET ||
        peer_addr_len_ < static_cast<socklen_t>(sizeof(sockaddr_in))) {
        return std::nullopt;
    }
    sockaddr_in sin{};
    std::memcpy(&sin, &peer_addr_, sizeof(sin));
    return sin;
}

// --- TcpListener ---

void TcpListener::bind_and_listen(const std::string& host, std::uint16_t port, int backlog) {
    stop();

    const UniqueAddrInfo addresses = resolve_tcp_addresses(host, port, true);
    int last_errno = EADDRNOTAVAIL;

    for (const addrinfo* rp = addresses.get(); rp != nullptr; rp = rp->ai_next) {
        const int fd = create_raw_tcp_socket(rp->ai_family, rp->ai_protocol, true, true);
        if (fd < 0) {
            last_errno = errno;
            continue;
        }

        Socket candidate(fd);
        candidate.set_reuseaddr(true);

        if (::bind(candidate.fd(), rp->ai_addr, rp->ai_addrlen) < 0) {
            last_errno = errno;
            continue;
        }

        if (::listen(candidate.fd(), backlog) < 0) {
            last_errno = errno;
            continue;
        }

        socket_ = std::move(candidate);
        return;
    }

    throw std::system_error(last_errno,
                            std::system_category(),
                            "TcpListener::bind_and_listen failed on " +
                                (host.empty() ? std::string("0.0.0.0") : host) + ":" +
                                std::to_string(port));
}

std::optional<TcpStream> TcpListener::accept() {
    if (!socket_.is_valid()) {
        throw std::system_error(EBADF, std::system_category(), "TcpListener::accept: not listening");
    }

    sockaddr_storage peer_addr{};
    socklen_t peer_len = sizeof(peer_addr);
    int client_fd = -1;

    while (true) {
        peer_len = sizeof(peer_addr);
        client_fd = ::accept4(socket_.fd(),
                              reinterpret_cast<sockaddr*>(&peer_addr),
                              &peer_len,
                              SOCK_NONBLOCK | SOCK_CLOEXEC);
        if (client_fd >= 0) {
            break;
        }
        if (errno == EINTR) {
            continue;
        }
        if (errno == EAGAIN || errno == EWOULDBLOCK) {
            return std::nullopt;
        }
        throw std::system_error(errno, std::system_category(), "TcpListener::accept: accept4 failed");
    }

    return TcpStream(Socket(client_fd), peer_addr, peer_len);
}

void TcpListener::stop() noexcept {
    socket_.reset();
}

std::uint16_t TcpListener::local_port() const {
    if (!socket_.is_valid()) {
        throw std::system_error(EBADF, std::system_category(), "TcpListener::local_port: not listening");
    }
    sockaddr_storage addr{};
    socklen_t len = sizeof(addr);
    if (::getsockname(socket_.fd(), reinterpret_cast<sockaddr*>(&addr), &len) < 0) {
        throw std::system_error(errno, std::system_category(), "TcpListener::local_port failed");
    }
    return extract_port(addr, len);
}

// --- TcpConnector ---

TcpConnector::TcpConnector(TcpConnector&& other) noexcept
    : socket_(std::move(other.socket_)),
      peer_addr_(other.peer_addr_),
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

TcpStream TcpConnector::connect(const std::string& host,
                                std::uint16_t port,
                                int timeout_ms) {
    if (host.empty()) {
        throw std::invalid_argument("TcpConnector::connect: host must not be empty");
    }

    const UniqueAddrInfo addresses = resolve_tcp_addresses(host, port, false);
    int last_errno = ECONNREFUSED;

    using Clock = std::chrono::steady_clock;
    const bool has_deadline = timeout_ms > 0;
    const auto deadline = has_deadline
        ? (Clock::now() + std::chrono::milliseconds(timeout_ms))
        : Clock::time_point{};

    for (const addrinfo* rp = addresses.get(); rp != nullptr; rp = rp->ai_next) {
        const int fd = create_raw_tcp_socket(rp->ai_family, rp->ai_protocol, true, true);
        if (fd < 0) {
            last_errno = errno;
            continue;
        }

        Socket candidate(fd);
        sockaddr_storage peer_storage{};
        socklen_t peer_len = 0;
        copy_sockaddr(rp->ai_addr, rp->ai_addrlen, peer_storage, peer_len);

        if (::connect(candidate.fd(), rp->ai_addr, rp->ai_addrlen) == 0) {
            return TcpStream(std::move(candidate), peer_storage, peer_len);
        }

        if (errno == EINPROGRESS || errno == EINTR) {
            int rem_ms = timeout_ms;
            if (has_deadline) {
                const auto rem = std::chrono::duration_cast<std::chrono::milliseconds>(
                    deadline - Clock::now());
                rem_ms = rem.count() > 0 ? static_cast<int>(rem.count()) : 0;
            }
            int poll_err = 0;
            if (poll_connect_ready(candidate.fd(), rem_ms, poll_err) == ConnectPollStatus::Ready) {
                return TcpStream(std::move(candidate), peer_storage, peer_len);
            }
            last_errno = (poll_err != 0) ? poll_err : ETIMEDOUT;
            continue;
        }

        last_errno = errno;
    }

    throw std::system_error(last_errno,
                            std::system_category(),
                            "TcpConnector::connect failed to " + host + ":" + std::to_string(port));
}

bool TcpConnector::start_connect(const std::string& host, std::uint16_t port) {
    if (host.empty()) {
        throw std::invalid_argument("TcpConnector::start_connect: host must not be empty");
    }

    close();

    const UniqueAddrInfo addresses = resolve_tcp_addresses(host, port, false);
    int last_errno = ECONNREFUSED;

    for (const addrinfo* rp = addresses.get(); rp != nullptr; rp = rp->ai_next) {
        const int fd = create_raw_tcp_socket(rp->ai_family, rp->ai_protocol, true, true);
        if (fd < 0) {
            last_errno = errno;
            continue;
        }

        Socket candidate(fd);
        if (::connect(candidate.fd(), rp->ai_addr, rp->ai_addrlen) == 0) {
            socket_ = std::move(candidate);
            copy_sockaddr(rp->ai_addr, rp->ai_addrlen, peer_addr_, peer_addr_len_);
            state_ = State::Connected;
            return true;
        }

        if (errno == EINPROGRESS || errno == EINTR) {
            socket_ = std::move(candidate);
            copy_sockaddr(rp->ai_addr, rp->ai_addrlen, peer_addr_, peer_addr_len_);
            state_ = State::Connecting;
            return false;
        }

        last_errno = errno;
    }

    throw std::system_error(last_errno,
                            std::system_category(),
                            "TcpConnector::start_connect failed to " + host + ":" + std::to_string(port));
}

std::optional<TcpStream> TcpConnector::finish_connect() {
    if (state_ == State::Disconnected) {
        throw std::system_error(ENOTCONN, std::system_category(), "TcpConnector::finish_connect: disconnected");
    }
    if (state_ == State::Connected) {
        return take_stream();
    }

    int err = 0;
    const ConnectPollStatus status = poll_connect_ready(socket_.fd(), 0, err);
    if (status == ConnectPollStatus::Pending) {
        return std::nullopt;
    }
    if (status == ConnectPollStatus::Failed) {
        close();
        throw std::system_error(err, std::system_category(), "TcpConnector::finish_connect failed");
    }

    state_ = State::Connected;
    return take_stream();
}

TcpStream TcpConnector::take_stream() {
    if (state_ != State::Connected || !socket_.is_valid()) {
        throw std::system_error(ENOTCONN, std::system_category(), "TcpConnector::take_stream: not connected");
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

// --- Zero-copy forwarding ---

SpliceFanoutResult splice_to_replicas(int src_fd,
                                      const std::vector<int>& dst_fds,
                                      uint64_t total_len,
                                      int progress_timeout_ms) {
    using Clock = std::chrono::steady_clock;

    SpliceFanoutResult result;
    result.replica_ok.assign(dst_fds.size(), true);

    if (dst_fds.empty()) {
        result.source_ok = (total_len == 0);
        return result;
    }

    if (total_len == 0) {
        result.source_ok = true;
        return result;
    }

    const std::size_t count = dst_fds.size();
    for (std::size_t i = 0; i < count; ++i) {
        if (dst_fds[i] < 0) {
            result.replica_ok[i] = false;
        }
    }

    // Build pipe per replica: pipes[count - 1] is the ingress pipe; pipes[0..count-2] receive tee() clones.
    std::vector<PipePair> pipes(count);
    std::size_t min_cap = std::numeric_limits<std::size_t>::max();
    for (std::size_t i = 0; i < count; ++i) {
        pipes[i] = PipePair::create(true, true);
        min_cap = std::min(min_cap, pipes[i].capacity());
    }
    const std::size_t batch_cap = std::min<std::size_t>(min_cap, 65536);

    PipePair& in_pipe = pipes[count - 1];
    uint64_t remaining = total_len;
    result.source_ok = true;

    while (remaining > 0) {
        const std::size_t want = static_cast<std::size_t>(std::min<uint64_t>(remaining, batch_cap));
        ssize_t in_bytes = -1;

        while (true) {
            in_bytes = ::splice(src_fd,
                                nullptr,
                                in_pipe.write_fd(),
                                nullptr,
                                want,
                                SPLICE_F_MOVE | SPLICE_F_NONBLOCK);
            if (in_bytes > 0) {
                break;
            }
            if (in_bytes == 0) {
                // Unexpected EOF before total_len bytes were read.
                result.source_ok = false;
                break;
            }
            if (errno == EINTR) {
                continue;
            }
            if (errno == EAGAIN || errno == EWOULDBLOCK) {
                if (!wait_single_fd(src_fd, POLLIN, progress_timeout_ms)) {
                    result.source_ok = false;
                    break;
                }
                continue;
            }
            result.source_ok = false;
            break;
        }

        if (!result.source_ok) {
            result.replica_ok.assign(result.replica_ok.size(), false);
            return result;
        }

        const auto n = static_cast<std::size_t>(in_bytes);
        remaining -= n;
        result.bytes_read += n;

        // Track bytes pending per pipe for this batch.
        std::vector<std::size_t> pending(count, 0);
        pending[count - 1] = n;

        // Duplicate ingress pipe buffers to replicas 0..count-2 via zero-copy tee().
        for (std::size_t i = 0; i + 1 < count; ++i) {
            if (!result.replica_ok[i]) {
                continue;
            }
            const ssize_t teed = ::tee(in_pipe.read_fd(),
                                       pipes[i].write_fd(),
                                       n,
                                       SPLICE_F_NONBLOCK);
            if (teed == static_cast<ssize_t>(n)) {
                pending[i] = n;
            } else {
                // Do not risk forwarding a partial/mismatched clone.
                if (teed > 0) {
                    discard_pipe_bytes(pipes[i].read_fd(), static_cast<std::size_t>(teed));
                }
                result.replica_ok[i] = false;
            }
        }

        // Discard ingress pipe immediately if the last replica already failed.
        if (!result.replica_ok[count - 1]) {
            discard_pipe_bytes(in_pipe.read_fd(), pending[count - 1]);
            pending[count - 1] = 0;
        }

        // Drain every active replica pipe concurrently via poll() with per-replica progress timeout.
        const auto now0 = Clock::now();
        std::vector<Clock::time_point> last_progress(count, now0);

        while (true) {
            std::vector<pollfd> pfds;
            std::vector<std::size_t> pfd_indices;
            pfds.reserve(count);
            pfd_indices.reserve(count);

            for (std::size_t i = 0; i < count; ++i) {
                if (result.replica_ok[i] && pending[i] > 0) {
                    // Attempt immediate non-blocking splice before polling.
                    while (pending[i] > 0) {
                        const ssize_t out = ::splice(pipes[i].read_fd(),
                                                     nullptr,
                                                     dst_fds[i],
                                                     nullptr,
                                                     pending[i],
                                                     SPLICE_F_MOVE | SPLICE_F_NONBLOCK);
                        if (out > 0) {
                            pending[i] -= static_cast<std::size_t>(out);
                            last_progress[i] = Clock::now();
                            continue;
                        }
                        if (out < 0 && errno == EINTR) {
                            continue;
                        }
                        if (out < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
                            break;
                        }
                        result.replica_ok[i] = false;
                        discard_pipe_bytes(pipes[i].read_fd(), pending[i]);
                        pending[i] = 0;
                        break;
                    }
                }
                if (result.replica_ok[i] && pending[i] > 0) {
                    pollfd p{};
                    p.fd = dst_fds[i];
                    p.events = POLLOUT;
                    pfds.push_back(p);
                    pfd_indices.push_back(i);
                }
            }

            if (pfds.empty()) {
                break;
            }

            int min_wait_ms = progress_timeout_ms;
            const auto now = Clock::now();
            if (progress_timeout_ms > 0) {
                for (std::size_t idx : pfd_indices) {
                    const auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(
                        now - last_progress[idx]);
                    const int rem = progress_timeout_ms - static_cast<int>(elapsed.count());
                    if (rem <= 0) {
                        result.replica_ok[idx] = false;
                        discard_pipe_bytes(pipes[idx].read_fd(), pending[idx]);
                        pending[idx] = 0;
                    } else {
                        min_wait_ms = std::min(min_wait_ms, rem);
                    }
                }
            } else if (progress_timeout_ms < 0) {
                min_wait_ms = -1;
            }

            // Re-check if all stalled replicas were retired above.
            bool any_pending = false;
            for (std::size_t idx : pfd_indices) {
                if (result.replica_ok[idx] && pending[idx] > 0) {
                    any_pending = true;
                    break;
                }
            }
            if (!any_pending) {
                break;
            }

            const int prc = ::poll(pfds.data(), pfds.size(), min_wait_ms);
            if (prc < 0 && errno == EINTR) {
                continue;
            }
            if (prc < 0) {
                for (std::size_t idx : pfd_indices) {
                    if (pending[idx] > 0) {
                        result.replica_ok[idx] = false;
                        discard_pipe_bytes(pipes[idx].read_fd(), pending[idx]);
                        pending[idx] = 0;
                    }
                }
                break;
            }
            if (prc == 0 && progress_timeout_ms >= 0) {
                const auto check_now = Clock::now();
                for (std::size_t idx : pfd_indices) {
                    if (!result.replica_ok[idx] || pending[idx] == 0) {
                        continue;
                    }
                    const auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(
                        check_now - last_progress[idx]);
                    if (elapsed.count() >= progress_timeout_ms) {
                        result.replica_ok[idx] = false;
                        discard_pipe_bytes(pipes[idx].read_fd(), pending[idx]);
                        pending[idx] = 0;
                    }
                }
            } else {
                for (std::size_t j = 0; j < pfds.size(); ++j) {
                    const std::size_t idx = pfd_indices[j];
                    if ((pfds[j].revents & (POLLERR | POLLHUP | POLLNVAL)) != 0) {
                        if (result.replica_ok[idx] && pending[idx] > 0) {
                            result.replica_ok[idx] = false;
                            discard_pipe_bytes(pipes[idx].read_fd(), pending[idx]);
                            pending[idx] = 0;
                        }
                    }
                }
            }
        }
    }

    return result;
}

bool sendfile_all(int dst_fd,
                  int file_fd,
                  off_t offset,
                  uint64_t length,
                  int progress_timeout_ms) {
    if (length == 0) {
        return true;
    }
    if (dst_fd < 0 || file_fd < 0) {
        return false;
    }

    uint64_t remaining = length;
    off_t current_offset = offset;
    while (remaining > 0) {
        const std::size_t to_send = static_cast<std::size_t>(
            std::min<uint64_t>(remaining, 1024ULL * 1024ULL));
        const ssize_t sent = ::sendfile(dst_fd, file_fd, &current_offset, to_send);
        if (sent > 0) {
            remaining -= static_cast<uint64_t>(sent);
            continue;
        }
        if (sent == 0) {
            return false; // Unexpected EOF
        }
        if (errno == EINTR) {
            continue;
        }
        if (errno == EAGAIN || errno == EWOULDBLOCK) {
            short revents = 0;
            if (!wait_single_fd(dst_fd, POLLOUT, progress_timeout_ms, &revents)) {
                return false;
            }
            if ((revents & POLLERR) != 0) {
                return false;
            }
            continue;
        }
        return false;
    }
    return true;
}

std::optional<std::pair<std::string, uint16_t>> parse_host_port(std::string_view endpoint) {
    if (endpoint.empty()) {
        return std::nullopt;
    }

    std::string_view host;
    std::string_view port_str;

    if (endpoint.front() == '[') {
        const auto close_bracket = endpoint.find(']');
        if (close_bracket == std::string_view::npos ||
            close_bracket + 2 >= endpoint.size() ||
            endpoint[close_bracket + 1] != ':') {
            return std::nullopt;
        }
        host = endpoint.substr(1, close_bracket - 1);
        port_str = endpoint.substr(close_bracket + 2);
    } else {
        const auto colon = endpoint.rfind(':');
        if (colon == std::string_view::npos || colon == 0 || colon + 1 >= endpoint.size()) {
            return std::nullopt;
        }
        host = endpoint.substr(0, colon);
        port_str = endpoint.substr(colon + 1);
    }

    if (host.empty() || port_str.empty()) {
        return std::nullopt;
    }

    unsigned int port_val = 0;
    const auto* begin = port_str.data();
    const auto* end = begin + port_str.size();
    const auto [ptr, ec] = std::from_chars(begin, end, port_val);
    if (ec != std::errc{} || ptr != end || port_val > 65535U) {
        return std::nullopt;
    }

    return std::make_pair(std::string(host), static_cast<uint16_t>(port_val));
}

} // namespace dfg::net
