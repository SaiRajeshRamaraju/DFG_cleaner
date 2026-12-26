#pragma once

#include "../network/rpc_types.hpp"
#include "../network/tcp_transport.hpp"

#include <cstdint>
#include <string>
#include <vector>

namespace dfg::client {

std::string format_error_payload(const std::vector<uint8_t>& payload);

bool upload_single_chunk(dfg::net::TcpStream& stream,
                         const std::string& local_path,
                         const dfg::protocol::Sha512Digest& file_hash,
                         uint64_t order_id,
                         uint64_t file_size,
                         uint64_t offset,
                         uint64_t chunk_size,
                         int timeout_ms,
                         std::string& error_out);

bool download_chunk_from_replica(const dfg::protocol::NodeEndpoint& replica,
                                 const dfg::protocol::Sha512Digest& file_hash,
                                 const dfg::protocol::ChunkLocationInfo& chunk,
                                 int out_fd,
                                 dfg::crypto::IncrementalHasher& file_sha512,
                                 int timeout_ms,
                                 std::string& error_out);

} // namespace dfg::client
