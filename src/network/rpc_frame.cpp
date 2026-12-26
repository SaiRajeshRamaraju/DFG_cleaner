#include "rpc_frame.hpp"
#include "rpc_codec.hpp"

#include <array>

namespace dfg::protocol {

bool send_frame(dfg::net::TcpStream& stream,
                MsgType type,
                const void* payload,
                std::size_t payload_len,
                int timeout_ms) {
    const auto hdr_bytes = encode_header(make_header(type, static_cast<uint64_t>(payload_len)));
    if (!stream.send_all(hdr_bytes.data(), hdr_bytes.size(), timeout_ms)) {
        return false;
    }
    if (payload_len == 0) {
        return true;
    }
    return stream.send_all(payload, payload_len, timeout_ms);
}

bool recv_frame(dfg::net::TcpStream& stream,
                MessageHeader& header_out,
                std::vector<uint8_t>& payload_out,
                uint64_t max_payload_len,
                int timeout_ms) {
    std::array<uint8_t, RPC_HEADER_SIZE> hdr_bytes{};
    if (!stream.recv_exact(hdr_bytes.data(), hdr_bytes.size(), timeout_ms)) {
        return false;
    }
    if (!decode_header(hdr_bytes.data(), hdr_bytes.size(), header_out) ||
        !validate_header(header_out) ||
        header_out.payload_len > max_payload_len) {
        return false;
    }
    payload_out.resize(static_cast<std::size_t>(header_out.payload_len));
    if (header_out.payload_len == 0) {
        return true;
    }
    return stream.recv_exact(payload_out.data(), payload_out.size(), timeout_ms);
}

} // namespace dfg::protocol
