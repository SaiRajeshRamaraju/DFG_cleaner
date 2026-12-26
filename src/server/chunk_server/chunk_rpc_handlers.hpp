#pragma once

#include "../../network/rpc_types.hpp"
#include "../../network/tcp_transport.hpp"
#include "chunk_store.hpp"

#include <cstdint>
#include <string>
#include <vector>

namespace dfg::cluster_server {

bool send_chunk_error(dfg::net::TcpStream& stream,
                      dfg::protocol::ErrorCode code,
                      const std::string& msg,
                      int timeout_ms);

bool handle_chunk_replication(dfg::net::TcpStream& stream,
                              const dfg::protocol::MessageHeader& hdr,
                              dfg::storage::IChunkStore& store,
                              uint64_t max_chunk_size,
                              int timeout_ms);

bool handle_download_chunk(dfg::net::TcpStream& stream,
                           const std::vector<uint8_t>& payload,
                           dfg::storage::IChunkStore& store,
                           int timeout_ms);

bool handle_repair_chunk(dfg::net::TcpStream& stream,
                         const std::vector<uint8_t>& payload,
                         dfg::storage::IChunkStore& store,
                         uint64_t max_chunk_size,
                         int timeout_ms);

bool handle_delete_chunk(dfg::net::TcpStream& stream,
                         const std::vector<uint8_t>& payload,
                         dfg::storage::IChunkStore& store,
                         int timeout_ms);

} // namespace dfg::cluster_server
