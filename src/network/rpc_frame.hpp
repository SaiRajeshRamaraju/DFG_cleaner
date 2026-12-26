#pragma once

#include "rpc_types.hpp"
#include "tcp_transport.hpp"

#include <cstddef>
#include <cstdint>
#include <vector>

namespace dfg::protocol {

bool send_frame(dfg::net::TcpStream& stream,
                MsgType type,
                const void* payload,
                std::size_t payload_len,
                int timeout_ms = 10000);

inline bool send_frame(dfg::net::TcpStream& stream,
                       MsgType type,
                       const std::vector<uint8_t>& payload = {},
                       int timeout_ms = 10000) {
    return send_frame(stream, type, payload.data(), payload.size(), timeout_ms);
}

bool recv_frame(dfg::net::TcpStream& stream,
                MessageHeader& header_out,
                std::vector<uint8_t>& payload_out,
                uint64_t max_payload_len = MAX_CONTROL_PAYLOAD_LEN,
                int timeout_ms = 10000);

} // namespace dfg::protocol
