#pragma once

#include "network/rpc/rpc_types.hpp"
#include "network/transport/tcp_transport.hpp"
#include "server/chunk_server/storage/chunk_store.hpp"

#include <cstdint>
#include <string>
#include <vector>

namespace dfg::cluster_server {

// Sends an ERROR_RESP frame carrying code and msg; false if sending fails.
bool send_chunk_error(dfg::net::TcpStream& stream,
                      dfg::protocol::ErrorCode code, const std::string& msg,
                      int timeout_ms);

// Receives a CHUNK_REPLICATION prefix, validates sizes against max_chunk_size,
// streams bytes into store, and replies with ack/error. Returns false if the
// connection should be closed.
bool handle_chunk_replication(dfg::net::TcpStream& stream,
                              const dfg::protocol::MessageHeader& hdr,
                              dfg::storage::IChunkStore& store,
                              uint64_t max_chunk_size, int timeout_ms);

// Handles DOWNLOAD_CHUNK by sending DOWNLOAD_RESP via zero-copy sendfile().
// Returns true if the connection may stay open.
bool handle_download_chunk(dfg::net::TcpStream& stream,
                           const std::vector<uint8_t>& payload,
                           dfg::storage::IChunkStore& store, int timeout_ms);

// Handles REPAIR_CHUNK by pulling the chunk from the source node and writing
// it with quarantine_corrupt_on_conflict=true. Returns true if keep-alive ok.
bool handle_repair_chunk(dfg::net::TcpStream& stream,
                         const std::vector<uint8_t>& payload,
                         dfg::storage::IChunkStore& store,
                         uint64_t max_chunk_size, int timeout_ms);

// Handles DELETE_CHUNK, treating ENOENT as success, and replies with
// DELETE_CHUNK_ACK or ERROR_RESP. Returns true if the connection may stay open.
bool handle_delete_chunk(dfg::net::TcpStream& stream,
                         const std::vector<uint8_t>& payload,
                         dfg::storage::IChunkStore& store, int timeout_ms);

} // namespace dfg::cluster_server
