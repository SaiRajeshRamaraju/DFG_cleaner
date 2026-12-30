#pragma once

#include "network/rpc/rpc_types.hpp"
#include "network/transport/tcp_transport.hpp"

#include <cstdint>
#include <string>
#include <vector>

namespace dfg::client {

// Decodes an ERROR_RESP payload to its message, or a fallback string.
std::string format_error_payload(const std::vector<uint8_t>& payload);

// Streams chunk_size bytes from local_path at offset in UPLOAD_CHUNK and
// verifies the matching UPLOAD_ACK. Sets error_out and returns false on error.
bool upload_single_chunk(dfg::net::TcpStream& stream,
                         const std::string& local_path,
                         const dfg::protocol::Sha512Digest& file_hash,
                         uint64_t order_id, uint64_t file_size, uint64_t offset,
                         uint64_t chunk_size, int timeout_ms,
                         std::string& error_out);

// Downloads chunk from replica into out_fd, checking size and SHA-256.
// Updates file_sha512 via a clone only after verification succeeds so failed
// retries do not corrupt caller state. Sets error_out and returns false on
// error.
bool download_chunk_from_replica(const dfg::protocol::NodeEndpoint& replica,
                                 const dfg::protocol::Sha512Digest& file_hash,
                                 const dfg::protocol::ChunkLocationInfo& chunk,
                                 int out_fd,
                                 dfg::crypto::IncrementalHasher& file_sha512,
                                 int timeout_ms, std::string& error_out);

} // namespace dfg::client
