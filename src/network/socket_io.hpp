#pragma once

#include "tcp_transport.hpp"

#include <string>

namespace dfg::net {

/**
 * Lightweight compatibility wrapper built on top of `TcpListener`/`TcpConnector`.
 *        Prefer using `Socket`, `TcpStream`, `TcpListener`, and `TcpConnector` directly in new code.
 */
class socket_io {
private:
    Socket socket_;
    std::string ip_;
    int port_;

public:
    socket_io(const std::string& ip, int port);
    ~socket_io() = default;

    socket_io(const socket_io&) = delete;
    socket_io& operator=(const socket_io&) = delete;
    socket_io(socket_io&&) noexcept = default;
    socket_io& operator=(socket_io&&) noexcept = default;

    int connect_to();
    int server_listen();
    [[nodiscard]] int release_fd() noexcept { return socket_.release(); }
};

} // namespace dfg::net
