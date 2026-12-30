#pragma once

#include "network/rpc/rpc_types.hpp"
#include "network/transport/tcp_transport.hpp"
#include "server/head_server/metadata/metadata_types.hpp"

#include <cstddef>
#include <optional>

namespace dfg::head_server {

// Handoff bundle carrying a client socket, parsed UPLOAD_CHUNK prefix,
// and precomputed transfer plan to an upload worker.
struct UploadTask {
    dfg::net::TcpStream stream;
    dfg::protocol::UploadChunkPrefix prefix{};
    dfg::metadata::ChunkTransferPlan plan;
};

// Executes one UPLOAD_CHUNK zero-copy fan-out task (splice/tee -> replica ACKs
// -> peer repair -> authoritative metadata commit -> UPLOAD_ACK). Drains
// idempotent retries without rewriting storage. Returns the client TcpStream
// if framing stayed intact for pool reuse, or nullopt on stream failure.
std::optional<dfg::net::TcpStream>
forward_chunk_upload(UploadTask task, dfg::metadata::IMetadataStore& metadata,
                     std::size_t replication_factor, int io_timeout_ms);

} // namespace dfg::head_server
