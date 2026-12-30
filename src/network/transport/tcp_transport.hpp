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
    explicit TcpStream(Socket socket);
    TcpStream(Socket socket, const sockaddr_in& peer_addr);
    TcpStream(Socket socket, const sockaddr_storage& peer_addr,
              socklen_t peer_addr_len);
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

    // Non-blocking single syscall wrappers: std::nullopt means
    // EAGAIN/EWOULDBLOCK; recv() returning 0 indicates peer EOF.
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

    // Timeout-bounded exact transfers (lack-of-progress timeout in ms; < 0
    // waits indefinitely).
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

    void shutdown(int how = SHUT_RDWR);
    void close() noexcept;

    [[nodiscard]] const std::string& peer_ip() const noexcept {
        return peer_ip_;
    }
    [[nodiscard]] std::uint16_t peer_port() const noexcept {
        return peer_port_;
    }
    [[nodiscard]] std::string peer_endpoint() const;
    [[nodiscard]] const sockaddr_storage& peer_addr() const noexcept {
        return peer_addr_;
    }
    [[nodiscard]] socklen_t peer_addr_len() const noexcept {
        return peer_addr_len_;
    }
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

    void bind_and_listen(const std::string& host, std::uint16_t port,
                         int backlog = SOMAXCONN);
    [[nodiscard]] std::optional<TcpStream> accept();
    void stop() noexcept;

    [[nodiscard]] int fd() const noexcept { return socket_.fd(); }
    [[nodiscard]] bool is_listening() const noexcept {
        return socket_.is_valid();
    }
    [[nodiscard]] Socket& socket() noexcept { return socket_; }
    [[nodiscard]] const Socket& socket() const noexcept { return socket_; }
    [[nodiscard]] std::uint16_t local_port() const;

private:
    Socket socket_;
};

// Outbound TCP connector supporting non-blocking EINPROGRESS and
// timeout-bounded connect.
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

    [[nodiscard]] static TcpStream
    connect(const std::string& host, std::uint16_t port, int timeout_ms = 5000);

    bool start_connect(const std::string& host, std::uint16_t port);
    [[nodiscard]] std::optional<TcpStream> finish_connect();
    [[nodiscard]] TcpStream take_stream();
    void close() noexcept;

    [[nodiscard]] int fd() const noexcept { return socket_.fd(); }
    [[nodiscard]] State state() const noexcept { return state_; }
    [[nodiscard]] bool is_connecting() const noexcept {
        return state_ == State::Connecting;
    }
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
