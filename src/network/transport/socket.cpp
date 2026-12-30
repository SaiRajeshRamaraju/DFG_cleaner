#include "network/transport/socket.hpp"

#include <algorithm>
#include <arpa/inet.h>
#include <cerrno>
#include <charconv>
#include <chrono>
#include <cstring>
#include <fcntl.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <system_error>
#include <unistd.h>

namespace dfg::net {
namespace {

// std::error_category adapter formatting getaddrinfo error codes.
class GaiErrorCategory final : public std::error_category {
public:
    const char* name() const noexcept override { return "getaddrinfo"; }
    std::string message(int ev) const override { return ::gai_strerror(ev); }
};

// Returns the process-wide GaiErrorCategory singleton.
const std::error_category& gai_category() noexcept {
    static const GaiErrorCategory instance;
    return instance;
}

// Sets a boolean int socket option; throws std::system_error on failure.
void set_bool_sockopt(int fd, int level, int optname, bool enable,
                      const char* context) {
    if (fd < 0) {
        throw std::system_error(EBADF, std::system_category(), context);
    }
    const int value = enable ? 1 : 0;
    if (::setsockopt(fd, level, optname, &value, sizeof(value)) < 0) {
        throw std::system_error(errno, std::system_category(), context);
    }
}

} // namespace

namespace detail {

UniqueAddrInfo resolve_tcp_addresses(const std::string& host, uint16_t port,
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
            throw std::system_error(errno, std::system_category(),
                                    "getaddrinfo failed");
        }
        throw std::system_error(rc, gai_category(), "getaddrinfo failed");
    }
    return UniqueAddrInfo(raw_result, &::freeaddrinfo);
}

int create_raw_tcp_socket(int domain, int protocol, bool nonblocking,
                          bool cloexec) noexcept {
    int type = SOCK_STREAM;
    if (nonblocking)
        type |= SOCK_NONBLOCK;
    if (cloexec)
        type |= SOCK_CLOEXEC;
    return ::socket(domain, type, protocol != 0 ? protocol : IPPROTO_TCP);
}

bool wait_single_fd(int fd, short events, int timeout_ms,
                    short* revents_out) noexcept {
    using Clock = std::chrono::steady_clock;

    pollfd pfd{};
    pfd.fd = fd;
    pfd.events = events;

    const bool has_deadline = timeout_ms > 0;
    const auto deadline =
        has_deadline ? (Clock::now() + std::chrono::milliseconds(timeout_ms))
                     : Clock::time_point{};

    while (true) {
        int wait_ms = timeout_ms;
        if (has_deadline) {
            const auto rem =
                std::chrono::duration_cast<std::chrono::milliseconds>(
                    deadline - Clock::now());
            if (rem.count() <= 0)
                return false;
            wait_ms = static_cast<int>(rem.count());
        } else if (timeout_ms < 0) {
            wait_ms = -1;
        }

        const int rc = ::poll(&pfd, 1, wait_ms);
        if (rc < 0 && errno == EINTR) {
            if (timeout_ms == 0)
                return false;
            continue;
        }
        if (rc <= 0)
            return false;
        if (revents_out != nullptr)
            *revents_out = pfd.revents;
        return true;
    }
}

void copy_sockaddr(const sockaddr* src, socklen_t len, sockaddr_storage& dst,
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

uint16_t extract_port(const sockaddr_storage& addr, socklen_t len) noexcept {
    if (addr.ss_family == AF_INET &&
        len >= static_cast<socklen_t>(sizeof(sockaddr_in))) {
        sockaddr_in sin{};
        std::memcpy(&sin, &addr, sizeof(sin));
        return ntohs(sin.sin_port);
    }
    if (addr.ss_family == AF_INET6 &&
        len >= static_cast<socklen_t>(sizeof(sockaddr_in6))) {
        sockaddr_in6 sin6{};
        std::memcpy(&sin6, &addr, sizeof(sin6));
        return ntohs(sin6.sin6_port);
    }
    return 0;
}

void extract_endpoint(const sockaddr_storage& addr, socklen_t len,
                      std::string& ip_out, uint16_t& port_out) {
    ip_out.clear();
    port_out = 0;
    if (addr.ss_family == AF_INET &&
        len >= static_cast<socklen_t>(sizeof(sockaddr_in))) {
        sockaddr_in sin{};
        std::memcpy(&sin, &addr, sizeof(sin));
        char buf[INET_ADDRSTRLEN]{};
        if (::inet_ntop(AF_INET, &sin.sin_addr, buf, sizeof(buf)) != nullptr)
            ip_out = buf;
        port_out = ntohs(sin.sin_port);
        return;
    }
    if (addr.ss_family == AF_INET6 &&
        len >= static_cast<socklen_t>(sizeof(sockaddr_in6))) {
        sockaddr_in6 sin6{};
        std::memcpy(&sin6, &addr, sizeof(sin6));
        char buf[INET6_ADDRSTRLEN]{};
        if (::inet_ntop(AF_INET6, &sin6.sin6_addr, buf, sizeof(buf)) != nullptr)
            ip_out = buf;
        port_out = ntohs(sin6.sin6_port);
    }
}

} // namespace detail

Socket::~Socket() {
    reset();
}

Socket& Socket::operator=(Socket&& other) noexcept {
    if (this != &other)
        reset(other.release());
    return *this;
}

Socket Socket::create_tcp(int domain, bool nonblocking, bool cloexec) {
    const int fd = detail::create_raw_tcp_socket(domain, IPPROTO_TCP,
                                                 nonblocking, cloexec);
    if (fd < 0) {
        throw std::system_error(errno, std::system_category(),
                                "Socket::create_tcp: socket failed");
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
        throw std::system_error(EBADF, std::system_category(),
                                "Socket::set_nonblocking: invalid socket");
    }
    const int flags = ::fcntl(fd_, F_GETFL, 0);
    if (flags < 0) {
        throw std::system_error(
            errno, std::system_category(),
            "Socket::set_nonblocking: fcntl(F_GETFL) failed");
    }
    const int updated = enable ? (flags | O_NONBLOCK) : (flags & ~O_NONBLOCK);
    if (::fcntl(fd_, F_SETFL, updated) < 0) {
        throw std::system_error(
            errno, std::system_category(),
            "Socket::set_nonblocking: fcntl(F_SETFL) failed");
    }
}

void Socket::set_reuseaddr(bool enable) {
    set_bool_sockopt(fd_, SOL_SOCKET, SO_REUSEADDR, enable,
                     "Socket::set_reuseaddr failed");
}

void Socket::set_reuseport(bool enable) {
    set_bool_sockopt(fd_, SOL_SOCKET, SO_REUSEPORT, enable,
                     "Socket::set_reuseport failed");
}

void Socket::set_nodelay(bool enable) {
    set_bool_sockopt(fd_, IPPROTO_TCP, TCP_NODELAY, enable,
                     "Socket::set_nodelay failed");
}

int Socket::get_error() const {
    if (!is_valid()) {
        throw std::system_error(EBADF, std::system_category(),
                                "Socket::get_error: invalid socket");
    }
    int err = 0;
    socklen_t len = sizeof(err);
    if (::getsockopt(fd_, SOL_SOCKET, SO_ERROR, &err, &len) < 0) {
        throw std::system_error(errno, std::system_category(),
                                "Socket::get_error: getsockopt failed");
    }
    return err;
}

PipePair::~PipePair() {
    close();
}

PipePair::PipePair(PipePair&& other) noexcept
    : fds_{std::exchange(other.fds_[0], -1), std::exchange(other.fds_[1], -1)} {
}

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
    if (nonblocking)
        flags |= O_NONBLOCK;
    if (cloexec)
        flags |= O_CLOEXEC;

    PipePair pair;
    if (::pipe2(pair.fds_, flags) < 0) {
        throw std::system_error(errno, std::system_category(),
                                "PipePair::create: pipe2 failed");
    }
    return pair;
}

std::size_t PipePair::capacity() const {
    if (!is_valid()) {
        throw std::system_error(EBADF, std::system_category(),
                                "PipePair::capacity: invalid pipe");
    }
    const int cap = ::fcntl(fds_[0], F_GETPIPE_SZ);
    if (cap <= 0) {
        throw std::system_error(
            errno, std::system_category(),
            "PipePair::capacity: fcntl(F_GETPIPE_SZ) failed");
    }
    return static_cast<std::size_t>(cap);
}

void PipePair::close() noexcept {
    for (int& fd : fds_) {
        if (fd >= 0) {
            ::close(fd);
            fd = -1;
        }
    }
}

std::optional<std::pair<std::string, uint16_t>>
parse_host_port(std::string_view endpoint) {
    if (endpoint.empty())
        return std::nullopt;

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
        if (colon == std::string_view::npos || colon == 0 ||
            colon + 1 >= endpoint.size()) {
            return std::nullopt;
        }
        host = endpoint.substr(0, colon);
        port_str = endpoint.substr(colon + 1);
    }

    if (host.empty() || port_str.empty())
        return std::nullopt;

    unsigned int port_val = 0;
    const auto* begin = port_str.data();
    const auto* end = begin + port_str.size();
    const auto [ptr, ec] = std::from_chars(begin, end, port_val);
    if (ec != std::errc{} || ptr != end || port_val > 65535U)
        return std::nullopt;
    return std::make_pair(std::string(host), static_cast<uint16_t>(port_val));
}

} // namespace dfg::net
