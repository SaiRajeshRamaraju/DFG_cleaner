#pragma once

#include "network/transport/socket.hpp"

#include <cstddef>
#include <cstdint>
#include <netinet/in.h>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <sys/socket.h>

namespace dfg::net {

// Move-only TCP connection owning a Socket with non-blocking and
// timeout-bounded I/O.
class TcpStream {
public:
    TcpStream() noexcept = default;
    // Takes ownership of socket and populates peer endpoint via getpeername().
    explicit TcpStream(Socket socket);
    // Takes ownership of socket using the provided IPv4 peer address.
    TcpStream(Socket socket, const sockaddr_in& peer_addr);
    // Takes ownership of socket using the provided peer sockaddr.
    TcpStream(Socket socket, const sockaddr_storage& peer_addr,
              socklen_t peer_addr_len);
    ~TcpStream() = default;

    TcpStream(const TcpStream&) = delete;
    TcpStream& operator=(const TcpStream&) = delete;

    TcpStream(TcpStream&& other) noexcept;
    TcpStream& operator=(TcpStream&& other) noexcept;

    // Returns the underlying socket fd, or -1 if closed.
    [[nodiscard]] int fd() const noexcept { return socket_.fd(); }
    // Returns true if the stream owns a valid socket.
    [[nodiscard]] bool is_valid() const noexcept { return socket_.is_valid(); }
    explicit operator bool() const noexcept { return is_valid(); }

    // Provides direct access to the owned Socket.
    [[nodiscard]] Socket& socket() noexcept { return socket_; }
    [[nodiscard]] const Socket& socket() const noexcept { return socket_; }
    // Transfers Socket ownership out and clears cached peer metadata.
    [[nodiscard]] Socket take_socket() noexcept;

    // Non-blocking single-syscall wrappers returning std::nullopt on
    // EAGAIN/EWOULDBLOCK; recv() returning 0 indicates peer EOF. Throw
    // std::system_error on socket errors or std::invalid_argument on null ptr
    // with non-zero size. send() passes MSG_NOSIGNAL.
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

    // Timeout-bounded exact transfers (per-step lack-of-progress timeout in
    // ms; < 0 waits indefinitely). Return false on EOF, error, invalid socket,
    // null pointer (with non-zero size), or timeout; swallow I/O errors.
    bool send_all(const void* data, std::size_t size,
                  int progress_timeout_ms = 10000);
    bool send_all(std::span<const std::byte> data,
                  int progress_timeout_ms = 10000) {
        return send_all(data.data(), data.size(), progress_timeout_ms);
    }
    bool recv_exact(void* buffer, std::size_t size,
                    int progress_timeout_ms = 10000);
    bool recv_exact(std::span<std::byte> buffer,
                    int progress_timeout_ms = 10000) {
        return recv_exact(buffer.data(), buffer.size(), progress_timeout_ms);
    }

    // Calls ::shutdown(how) if valid, ignoring ENOTCONN; throws on error.
    void shutdown(int how = SHUT_RDWR);
    // Closes the socket and clears cached peer metadata.
    void close() noexcept;

    // Returns cached peer IP string, or empty if unavailable.
    [[nodiscard]] const std::string& peer_ip() const noexcept {
        return peer_ip_;
    }
    // Returns cached peer port in host order, or 0 if unavailable.
    [[nodiscard]] std::uint16_t peer_port() const noexcept {
        return peer_port_;
    }
    // Returns "ip:port" (or "[ip]:port" for IPv6), or empty if unknown.
    [[nodiscard]] std::string peer_endpoint() const;
    // Returns the cached raw peer sockaddr_storage.
    [[nodiscard]] const sockaddr_storage& peer_addr() const noexcept {
        return peer_addr_;
    }
    // Returns the valid byte length of peer_addr().
    [[nodiscard]] socklen_t peer_addr_len() const noexcept {
        return peer_addr_len_;
    }
    // Returns peer address as sockaddr_in if IPv4, else std::nullopt.
    [[nodiscard]] std::optional<sockaddr_in> peer_addr_v4() const noexcept;

private:
    Socket socket_;
    sockaddr_storage peer_addr_{};
    socklen_t peer_addr_len_ = 0;
    std::string peer_ip_;
    std::uint16_t peer_port_ = 0;
};

// Non-blocking TCP listening server owning a Socket and producing TcpStreams.
class TcpListener {
public:
    TcpListener() noexcept = default;
    ~TcpListener() = default;

    TcpListener(const TcpListener&) = delete;
    TcpListener& operator=(const TcpListener&) = delete;

    TcpListener(TcpListener&&) noexcept = default;
    TcpListener& operator=(TcpListener&&) noexcept = default;

    // Stops any active listener, resolves host:port, and binds/listens on the
    // first usable address (non-blocking, CLOEXEC, SO_REUSEADDR). Throws
    // std::system_error if none succeed.
    void bind_and_listen(const std::string& host, std::uint16_t port,
                         int backlog = SOMAXCONN);
    // Accepts one client as a non-blocking, CLOEXEC TcpStream. Returns
    // std::nullopt on EAGAIN/EWOULDBLOCK; throws std::system_error on error.
    [[nodiscard]] std::optional<TcpStream> accept();
    // Closes the listening socket.
    void stop() noexcept;

    // Returns the listening socket fd, or -1 if stopped.
    [[nodiscard]] int fd() const noexcept { return socket_.fd(); }
    // Returns true if bound and listening.
    [[nodiscard]] bool is_listening() const noexcept {
        return socket_.is_valid();
    }
    // Provides direct access to the listening Socket.
    [[nodiscard]] Socket& socket() noexcept { return socket_; }
    [[nodiscard]] const Socket& socket() const noexcept { return socket_; }
    // Queries getsockname() for the bound port; throws std::system_error.
    [[nodiscard]] std::uint16_t local_port() const;

private:
    Socket socket_;
};

// Outbound TCP connector supporting non-blocking EINPROGRESS and
// timeout-bounded connect.
class TcpConnector {
public:
    // Lifecycle state of an asynchronous connect attempt.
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

    // Connects using a total timeout_ms budget (< 0 waits forever, 0 polls
    // once). Returns a non-blocking TcpStream; throws std::invalid_argument on
    // empty host or std::system_error if all candidates fail.
    [[nodiscard]] static TcpStream
    connect(const std::string& host, std::uint16_t port, int timeout_ms = 5000);

    // Starts a non-blocking connect after closing any prior attempt. Returns
    // true if connected immediately, false if EINPROGRESS (poll fd() for
    // POLLOUT then call finish_connect()). Throws on empty host or failure.
    bool start_connect(const std::string& host, std::uint16_t port);
    // Checks completion of an in-flight connect. Returns std::nullopt if still
    // pending, or a TcpStream when ready (resetting to Disconnected). Closes
    // and throws std::system_error on failure or if disconnected.
    [[nodiscard]] std::optional<TcpStream> finish_connect();
    // Moves out the established TcpStream and resets state to Disconnected.
    // Throws std::system_error(ENOTCONN) if not Connected.
    [[nodiscard]] TcpStream take_stream();
    // Closes any owned socket and resets state to Disconnected.
    void close() noexcept;

    // Returns the connector socket fd, or -1 if none.
    [[nodiscard]] int fd() const noexcept { return socket_.fd(); }
    // Returns the current connection state.
    [[nodiscard]] State state() const noexcept { return state_; }
    // Returns true if a non-blocking connect is in progress.
    [[nodiscard]] bool is_connecting() const noexcept {
        return state_ == State::Connecting;
    }
    // Returns true if connected and ready for take_stream().
    [[nodiscard]] bool is_connected() const noexcept {
        return state_ == State::Connected;
    }

private:
    Socket socket_;
    sockaddr_storage peer_addr_{};
    socklen_t peer_addr_len_ = 0;
    State state_ = State::Disconnected;
};

} // namespace dfg::net
