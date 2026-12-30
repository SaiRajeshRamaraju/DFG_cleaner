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
    // Takes ownership of an open fd (or -1 for an empty Socket).
    explicit Socket(int fd) noexcept : fd_(fd) {}
    // Closes the owned fd if valid.
    ~Socket();

    Socket(const Socket&) = delete;
    Socket& operator=(const Socket&) = delete;

    Socket(Socket&& other) noexcept : fd_(std::exchange(other.fd_, -1)) {}
    Socket& operator=(Socket&& other) noexcept;

    // Creates a TCP socket; throws std::system_error on failure.
    [[nodiscard]] static Socket create_tcp(int domain = AF_INET,
                                           bool nonblocking = true,
                                           bool cloexec = true);

    // Returns the owned fd, or -1 if invalid.
    [[nodiscard]] int fd() const noexcept { return fd_; }
    // Returns true if this Socket owns a non-negative fd.
    [[nodiscard]] bool is_valid() const noexcept { return fd_ >= 0; }
    explicit operator bool() const noexcept { return is_valid(); }

    // Relinquishes ownership and returns the raw fd (or -1).
    [[nodiscard]] int release() noexcept { return std::exchange(fd_, -1); }
    // Closes the current fd (if different) and takes ownership of new_fd.
    void reset(int new_fd = -1) noexcept;

    // Toggles O_NONBLOCK; throws std::system_error on failure.
    void set_nonblocking(bool enable = true);
    // Toggles SO_REUSEADDR; throws std::system_error on failure.
    void set_reuseaddr(bool enable = true);
    // Toggles SO_REUSEPORT; throws std::system_error on failure.
    void set_reuseport(bool enable = true);
    // Toggles TCP_NODELAY; throws std::system_error on failure.
    void set_nodelay(bool enable = true);
    // Reads and clears SO_ERROR; throws std::system_error on failure.
    [[nodiscard]] int get_error() const;

private:
    int fd_ = -1;
};

// Move-only RAII wrapper around a Linux pipe2() descriptor pair.
class PipePair {
public:
    PipePair() noexcept = default;
    // Closes both pipe endpoints if open.
    ~PipePair();

    PipePair(const PipePair&) = delete;
    PipePair& operator=(const PipePair&) = delete;

    PipePair(PipePair&& other) noexcept;
    PipePair& operator=(PipePair&& other) noexcept;

    // Creates a pipe pair; throws std::system_error on failure.
    [[nodiscard]] static PipePair create(bool nonblocking = true,
                                         bool cloexec = true);

    // Returns the read-end fd, or -1 if closed.
    [[nodiscard]] int read_fd() const noexcept { return fds_[0]; }
    // Returns the write-end fd, or -1 if closed.
    [[nodiscard]] int write_fd() const noexcept { return fds_[1]; }
    // Returns true if both read and write fds are valid.
    [[nodiscard]] bool is_valid() const noexcept {
        return fds_[0] >= 0 && fds_[1] >= 0;
    }
    // Returns pipe buffer size via F_GETPIPE_SZ; throws on error.
    [[nodiscard]] std::size_t capacity() const;

    // Closes both pipe endpoints and resets them to -1.
    void close() noexcept;

private:
    int fds_[2] = {-1, -1};
};

// Parses host:port (including bracketed IPv6 [::1]:8080) into host and port.
// Returns std::nullopt on malformed input or port > 65535.
std::optional<std::pair<std::string, uint16_t>>
parse_host_port(std::string_view endpoint);

namespace detail {

using UniqueAddrInfo = std::unique_ptr<addrinfo, decltype(&::freeaddrinfo)>;

// Resolves host:port to TCP addrinfo entries (IPv4 wildcard if passive and
// host is empty). Throws std::system_error on getaddrinfo failure.
UniqueAddrInfo resolve_tcp_addresses(const std::string& host, uint16_t port,
                                     bool passive);
// Creates a raw SOCK_STREAM socket (IPPROTO_TCP when protocol is 0), returning
// -1 with errno set on failure.
int create_raw_tcp_socket(int domain, int protocol, bool nonblocking,
                          bool cloexec) noexcept;
// Polls fd for events up to timeout_ms (< 0 waits forever, 0 polls once).
// Retries EINTR when timeout_ms != 0; writes revents_out on readiness.
bool wait_single_fd(int fd, short events, int timeout_ms,
                    short* revents_out = nullptr) noexcept;
// Zero-initializes dst and copies up to sizeof(sockaddr_storage) bytes from
// src, setting dst_len (0 if src is null or len is 0).
void copy_sockaddr(const sockaddr* src, socklen_t len, sockaddr_storage& dst,
                   socklen_t& dst_len) noexcept;
// Extracts the host-order port from an IPv4/IPv6 sockaddr, or 0 if unknown.
uint16_t extract_port(const sockaddr_storage& addr, socklen_t len) noexcept;
// Formats an IPv4/IPv6 sockaddr into ip_out and host-order port_out.
// Leaves outputs empty/0 if the address family or length is invalid.
void extract_endpoint(const sockaddr_storage& addr, socklen_t len,
                      std::string& ip_out, uint16_t& port_out);

} // namespace detail

} // namespace dfg::net
