#include "network/transport/tcp_transport.hpp"

#include <cerrno>
#include <cstring>
#include <poll.h>
#include <stdexcept>
#include <system_error>

namespace dfg::net {

TcpStream::TcpStream(Socket socket) : socket_(std::move(socket)) {
    if (socket_.is_valid()) {
        sockaddr_storage addr{};
        socklen_t len = sizeof(addr);
        if (::getpeername(socket_.fd(), reinterpret_cast<sockaddr*>(&addr),
                          &len) == 0) {
            detail::copy_sockaddr(reinterpret_cast<const sockaddr*>(&addr), len,
                                  peer_addr_, peer_addr_len_);
            detail::extract_endpoint(peer_addr_, peer_addr_len_, peer_ip_,
                                     peer_port_);
        }
    }
}

TcpStream::TcpStream(Socket socket, const sockaddr_in& peer_addr)
    : socket_(std::move(socket)) {
    detail::copy_sockaddr(reinterpret_cast<const sockaddr*>(&peer_addr),
                          static_cast<socklen_t>(sizeof(peer_addr)), peer_addr_,
                          peer_addr_len_);
    detail::extract_endpoint(peer_addr_, peer_addr_len_, peer_ip_, peer_port_);
}

TcpStream::TcpStream(Socket socket, const sockaddr_storage& peer_addr,
                     socklen_t peer_addr_len)
    : socket_(std::move(socket)) {
    detail::copy_sockaddr(reinterpret_cast<const sockaddr*>(&peer_addr),
                          peer_addr_len, peer_addr_, peer_addr_len_);
    detail::extract_endpoint(peer_addr_, peer_addr_len_, peer_ip_, peer_port_);
}

TcpStream::TcpStream(TcpStream&& other) noexcept
    : socket_(std::move(other.socket_)), peer_addr_(other.peer_addr_),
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
    if (!socket_.is_valid())
        throw std::system_error(EBADF, std::system_category(),
                                "TcpStream::send: invalid socket");
    if (size == 0)
        return std::size_t{0};
    if (data == nullptr)
        throw std::invalid_argument("TcpStream::send: null data pointer");

    ssize_t n = -1;
    do {
        n = ::send(socket_.fd(), data, size, MSG_NOSIGNAL);
    } while (n < 0 && errno == EINTR);

    if (n < 0) {
        if (errno == EAGAIN || errno == EWOULDBLOCK)
            return std::nullopt;
        throw std::system_error(errno, std::system_category(),
                                "TcpStream::send failed");
    }
    return static_cast<std::size_t>(n);
}

std::optional<std::size_t> TcpStream::recv(void* buffer, std::size_t size) {
    if (!socket_.is_valid())
        throw std::system_error(EBADF, std::system_category(),
                                "TcpStream::recv: invalid socket");
    if (size == 0)
        return std::size_t{0};
    if (buffer == nullptr)
        throw std::invalid_argument("TcpStream::recv: null buffer pointer");

    ssize_t n = -1;
    do {
        n = ::recv(socket_.fd(), buffer, size, 0);
    } while (n < 0 && errno == EINTR);

    if (n < 0) {
        if (errno == EAGAIN || errno == EWOULDBLOCK)
            return std::nullopt;
        throw std::system_error(errno, std::system_category(),
                                "TcpStream::recv failed");
    }
    return static_cast<std::size_t>(n);
}

bool TcpStream::send_all(const void* data, std::size_t size,
                         int progress_timeout_ms) {
    if (size == 0)
        return true;
    if (!socket_.is_valid() || data == nullptr)
        return false;

    const auto* ptr = static_cast<const uint8_t*>(data);
    std::size_t remaining = size;
    while (remaining > 0) {
        try {
            const auto sent = send(ptr, remaining);
            if (sent.has_value()) {
                if (*sent == 0)
                    return false;
                ptr += *sent;
                remaining -= *sent;
                continue;
            }
        } catch (const std::system_error&) {
            return false;
        }
        short revents = 0;
        if (!detail::wait_single_fd(socket_.fd(), POLLOUT, progress_timeout_ms,
                                    &revents))
            return false;
        if ((revents & POLLERR) != 0)
            return false;
    }
    return true;
}

bool TcpStream::recv_exact(void* buffer, std::size_t size,
                           int progress_timeout_ms) {
    if (size == 0)
        return true;
    if (!socket_.is_valid() || buffer == nullptr)
        return false;

    auto* ptr = static_cast<uint8_t*>(buffer);
    std::size_t remaining = size;
    while (remaining > 0) {
        try {
            const auto recvd = recv(ptr, remaining);
            if (recvd.has_value()) {
                if (*recvd == 0)
                    return false;
                ptr += *recvd;
                remaining -= *recvd;
                continue;
            }
        } catch (const std::system_error&) {
            return false;
        }
        if (!detail::wait_single_fd(socket_.fd(), POLLIN, progress_timeout_ms))
            return false;
    }
    return true;
}

void TcpStream::shutdown(int how) {
    if (!socket_.is_valid())
        return;
    if (::shutdown(socket_.fd(), how) < 0 && errno != ENOTCONN) {
        throw std::system_error(errno, std::system_category(),
                                "TcpStream::shutdown failed");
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
    if (peer_ip_.empty())
        return {};
    if (peer_addr_.ss_family == AF_INET6)
        return "[" + peer_ip_ + "]:" + std::to_string(peer_port_);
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

} // namespace dfg::net
