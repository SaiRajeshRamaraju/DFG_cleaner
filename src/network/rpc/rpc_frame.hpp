#pragma once

#include "network/rpc/rpc_types.hpp"
#include "network/transport/tcp_transport.hpp"

#include <cstddef>
#include <cstdint>
#include <vector>

namespace dfg::protocol {

// Writes a framed RPC header followed by payload_len bytes using
// stream.send_all() with per-step timeout_ms. Returns false on I/O failure
// or timeout; payload may be null when payload_len is 0.
bool send_frame(dfg::net::TcpStream& stream, MsgType type, const void* payload,
                std::size_t payload_len, int timeout_ms = 10000);

// Convenience overload sending a byte-vector payload.
inline bool send_frame(dfg::net::TcpStream& stream, MsgType type,
                       const std::vector<uint8_t>& payload = {},
                       int timeout_ms = 10000) {
    return send_frame(stream, type, payload.data(), payload.size(), timeout_ms);
}

// Reads and validates a framed RPC header and its payload into payload_out.
// Rejects invalid headers or payloads exceeding max_payload_len, returning
// false on validation failure, EOF, I/O error, or timeout.
bool recv_frame(dfg::net::TcpStream& stream, MessageHeader& header_out,
                std::vector<uint8_t>& payload_out,
                uint64_t max_payload_len = MAX_CONTROL_PAYLOAD_LEN,
                int timeout_ms = 10000);

} // namespace dfg::protocol
