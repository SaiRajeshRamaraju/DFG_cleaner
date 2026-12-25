#pragma once

#include <cstddef>
#include <cstdint>
#include <netinet/in.h>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <sys/socket.h>
#include <sys/types.h>
#include <utility>
#include <vector>

namespace dfg::net {

/**
 * Move-only RAII wrapper around a POSIX socket file descriptor.
 */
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

/**
 * Move-only RAII wrapper around a Linux pipe pair (`pipe2(..., O_NONBLOCK | O_CLOEXEC)`).
 */
class PipePair {
public:
    PipePair() noexcept = default;
    ~PipePair();

    PipePair(const PipePair&) = delete;
    PipePair& operator=(const PipePair&) = delete;

    PipePair(PipePair&& other) noexcept;
    PipePair& operator=(PipePair&& other) noexcept;

    [[nodiscard]] static PipePair create(bool nonblocking = true, bool cloexec = true);

    [[nodiscard]] int read_fd() const noexcept { return fds_[0]; }
    [[nodiscard]] int write_fd() const noexcept { return fds_[1]; }
    [[nodiscard]] bool is_valid() const noexcept { return fds_[0] >= 0 && fds_[1] >= 0; }
    [[nodiscard]] std::size_t capacity() const;

    void close() noexcept;

private:
    int fds_[2] = {-1, -1};
};

/**
 * Move-only TCP connection owning a `Socket` with non-blocking and timeout-bounded I/O.
 */
class TcpStream {
public:
    TcpStream() noexcept = default;
    explicit TcpStream(Socket socket);
    TcpStream(Socket socket, const sockaddr_in& peer_addr);
    TcpStream(Socket socket, const sockaddr_storage& peer_addr, socklen_t peer_addr_len);
    ~TcpStream() = default;

    TcpStream(const TcpStream&) = delete;
    TcpStream& operator=(const TcpStream&) = delete;

    TcpStream(TcpStream&& other) noexcept;
    TcpStream& operator=(TcpStream&& other) noexcept;

    [[nodiscard]] int fd() const noexcept { return socket_.fd(); }
    [[nodiscard]] bool is_valid() const noexcept { return socket_.is_valid(); }
    explicit operator bool() const noexcept { return is_valid(); }

    [[nodiscard]] Socket& socket() noexcept { return socket_; }
    [[nodiscard]] const Socket& socket() const noexcept { return socket_; }
    [[nodiscard]] Socket take_socket() noexcept;

    // Non-blocking single syscall wrappers: std::nullopt means EAGAIN/EWOULDBLOCK;
    // recv() returning 0 indicates peer EOF.
    std::optional<std::size_t> send(const void* data, std::size_t size);
    std::optional<std::size_t> send(std::span<const std::byte> data) {
        return send(data.data(), data.size());
    }
    std::optional<std::size_t> send(std::string_view data) {
        return send(data.data(), data.size());
    }

    std::optional<std::size_t> recv(void* buffer, std::size_t size);
    std::optional<std::size_t> recv(std::span<std::byte> buffer) {
        return recv(buffer.data(), buffer.size());
    }

    // Timeout-bounded exact transfers (lack-of-progress timeout in ms; < 0 waits indefinitely).
    // Returns false on EOF (for recv_exact) or timeout/peer disconnect.
    bool send_all(const void* data, std::size_t size, int progress_timeout_ms = 10000);
    bool send_all(std::span<const std::byte> data, int progress_timeout_ms = 10000) {
        return send_all(data.data(), data.size(), progress_timeout_ms);
    }
    bool recv_exact(void* buffer, std::size_t size, int progress_timeout_ms = 10000);
    bool recv_exact(std::span<std::byte> buffer, int progress_timeout_ms = 10000) {
        return recv_exact(buffer.data(), buffer.size(), progress_timeout_ms);
    }

    void shutdown(int how = SHUT_RDWR);
    void close() noexcept;

    [[nodiscard]] const std::string& peer_ip() const noexcept { return peer_ip_; }
    [[nodiscard]] std::uint16_t peer_port() const noexcept { return peer_port_; }
    [[nodiscard]] std::string peer_endpoint() const;
    [[nodiscard]] const sockaddr_storage& peer_addr() const noexcept { return peer_addr_; }
    [[nodiscard]] socklen_t peer_addr_len() const noexcept { return peer_addr_len_; }
    [[nodiscard]] std::optional<sockaddr_in> peer_addr_v4() const noexcept;

private:
    Socket socket_;
    sockaddr_storage peer_addr_{};
    socklen_t peer_addr_len_ = 0;
    std::string peer_ip_;
    std::uint16_t peer_port_ = 0;
};

/**
 * Non-blocking TCP listening server owning a `Socket` and producing `TcpStream`s.
 */
class TcpListener {
public:
    TcpListener() noexcept = default;
    ~TcpListener() = default;

    TcpListener(const TcpListener&) = delete;
    TcpListener& operator=(const TcpListener&) = delete;

    TcpListener(TcpListener&&) noexcept = default;
    TcpListener& operator=(TcpListener&&) noexcept = default;

    void bind_and_listen(const std::string& host, std::uint16_t port, int backlog = SOMAXCONN);
    [[nodiscard]] std::optional<TcpStream> accept();
    void stop() noexcept;

    [[nodiscard]] int fd() const noexcept { return socket_.fd(); }
    [[nodiscard]] bool is_listening() const noexcept { return socket_.is_valid(); }
    [[nodiscard]] Socket& socket() noexcept { return socket_; }
    [[nodiscard]] const Socket& socket() const noexcept { return socket_; }
    [[nodiscard]] std::uint16_t local_port() const;

private:
    Socket socket_;
};

/**
 * Outbound TCP connector supporting non-blocking `EINPROGRESS` and timeout-bounded connect.
 */
class TcpConnector {
public:
    enum class State {
        Disconnected,
        Connecting,
        Connected
    };

    TcpConnector() noexcept = default;
    ~TcpConnector() = default;

    TcpConnector(const TcpConnector&) = delete;
    TcpConnector& operator=(const TcpConnector&) = delete;

    TcpConnector(TcpConnector&& other) noexcept;
    TcpConnector& operator=(TcpConnector&& other) noexcept;

    [[nodiscard]] static TcpStream connect(const std::string& host,
                                           std::uint16_t port,
                                           int timeout_ms = 5000);

    bool start_connect(const std::string& host, std::uint16_t port);
    [[nodiscard]] std::optional<TcpStream> finish_connect();
    [[nodiscard]] TcpStream take_stream();
    void close() noexcept;

    [[nodiscard]] int fd() const noexcept { return socket_.fd(); }
    [[nodiscard]] State state() const noexcept { return state_; }
    [[nodiscard]] bool is_connecting() const noexcept { return state_ == State::Connecting; }
    [[nodiscard]] bool is_connected() const noexcept { return state_ == State::Connected; }

private:
    Socket socket_;
    sockaddr_storage peer_addr_{};
    socklen_t peer_addr_len_ = 0;
    State state_ = State::Disconnected;
};

struct SpliceFanoutResult {
    bool source_ok = false;
    uint64_t bytes_read = 0;
    std::vector<bool> replica_ok;
};

/**
 * Forwards `total_len` raw bytes from non-blocking `src_fd` to one or more
 *        non-blocking destination sockets using Linux `pipe2()` / `splice()` / `tee()`.
 *        Avoids buffering full chunks in userspace RAM.
 */
SpliceFanoutResult splice_to_replicas(int src_fd,
                                      const std::vector<int>& dst_fds,
                                      uint64_t total_len,
                                      int progress_timeout_ms = 10000);

/**
 * Streams `length` bytes from a regular file descriptor `file_fd` starting at `offset`
 *        to non-blocking socket `dst_fd` via Linux `sendfile()`.
 */
bool sendfile_all(int dst_fd,
                  int file_fd,
                  off_t offset,
                  uint64_t length,
                  int progress_timeout_ms = 10000);

/**
 * Parses `host:port` (including bracketed IPv6 `[::1]:8080`) into host and port.
 */
std::optional<std::pair<std::string, uint16_t>> parse_host_port(std::string_view endpoint);

} // namespace dfg::net
