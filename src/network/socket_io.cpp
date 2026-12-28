#include "socket_io.hpp"

#include <iostream>
#include <stdexcept>
#include <system_error>

namespace dfg::net {

socket_io::socket_io(const std::string& ip, int port) : ip_(ip), port_(port) {
    if (port < 0 || port > 65535) {
        throw std::invalid_argument("Invalid TCP port");
    }
}

int socket_io::connect_to() {
    try {
        TcpStream stream =
            TcpConnector::connect(ip_, static_cast<uint16_t>(port_));
        socket_ = stream.take_socket();
        return socket_.fd();
    } catch (const std::system_error& err) {
        std::cerr << "Connection to server failed: " << err.what() << "\n";
        return -1;
    }
}

int socket_io::server_listen() {
    try {
        TcpListener listener;
        listener.bind_and_listen(ip_, static_cast<uint16_t>(port_));
        socket_ = Socket(listener.socket().release());
        return socket_.fd();
    } catch (const std::system_error& err) {
        std::cerr << "Socket bind/listen failed: " << err.what() << "\n";
        return -1;
    }
}

} // namespace dfg::net
