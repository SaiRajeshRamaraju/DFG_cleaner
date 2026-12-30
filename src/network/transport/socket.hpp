#pragma once

#include <cstddef>
#include <cstdint>
#include <memory>
#include <netdb.h>
#include <optional>
#include <string>
#include <string_view>
#include <sys/socket.h>
#include <utility>

namespace dfg::net {

// Move-only RAII wrapper around a POSIX socket file descriptor.
class Socket {
public:
    Socket() noexcept = default;
    explicit Socket(int fd) noexcept : fd_(fd) {}
    ~Socket();

    Socket(const Socket&) = delete;
    Socket& operator=(const Socket&) = delete;

    Socket(Socket&& other) noexcept : fd_(std::exchange(other.fd_, -1)) {}
    Socket& operator=(Socket&& other) noexcept;

    [[nodiscard]] static Socket create_tcp(int domain = AF_INET,
                                           bool nonblocking = true,
                                           bool cloexec = true);

    [[nodiscard]] int fd() const noexcept { return fd_; }
    [[nodiscard]] bool is_valid() const noexcept { return fd_ >= 0; }
    explicit operator bool() const noexcept { return is_valid(); }

    [[nodiscard]] int release() noexcept { return std::exchange(fd_, -1); }
    void reset(int new_fd = -1) noexcept;

    void set_nonblocking(bool enable = true);
    void set_reuseaddr(bool enable = true);
    void set_reuseport(bool enable = true);
    void set_nodelay(bool enable = true);
    [[nodiscard]] int get_error() const;

private:
    int fd_ = -1;
};

// Move-only RAII wrapper around a Linux pipe pair (pipe2(..., O_NONBLOCK |
// O_CLOEXEC)).
class PipePair {
public:
    PipePair() noexcept = default;
    ~PipePair();

    PipePair(const PipePair&) = delete;
    PipePair& operator=(const PipePair&) = delete;

    PipePair(PipePair&& other) noexcept;
    PipePair& operator=(PipePair&& other) noexcept;

    [[nodiscard]] static PipePair create(bool nonblocking = true,
                                         bool cloexec = true);

    [[nodiscard]] int read_fd() const noexcept { return fds_[0]; }
    [[nodiscard]] int write_fd() const noexcept { return fds_[1]; }
    [[nodiscard]] bool is_valid() const noexcept {
        return fds_[0] >= 0 && fds_[1] >= 0;
    }
    [[nodiscard]] std::size_t capacity() const;

    void close() noexcept;

private:
    int fds_[2] = {-1, -1};
};

// Parses host:port (including bracketed IPv6 [::1]:8080) into host and port.
std::optional<std::pair<std::string, uint16_t>>
parse_host_port(std::string_view endpoint);

namespace detail {

using UniqueAddrInfo = std::unique_ptr<addrinfo, decltype(&::freeaddrinfo)>;

UniqueAddrInfo resolve_tcp_addresses(const std::string& host, uint16_t port,
                                     bool passive);
int create_raw_tcp_socket(int domain, int protocol, bool nonblocking,
                          bool cloexec) noexcept;
bool wait_single_fd(int fd, short events, int timeout_ms,
                    short* revents_out = nullptr) noexcept;
void copy_sockaddr(const sockaddr* src, socklen_t len, sockaddr_storage& dst,
                   socklen_t& dst_len) noexcept;
uint16_t extract_port(const sockaddr_storage& addr, socklen_t len) noexcept;
void extract_endpoint(const sockaddr_storage& addr, socklen_t len,
                      std::string& ip_out, uint16_t& port_out);

} // namespace detail

} // namespace dfg::net
