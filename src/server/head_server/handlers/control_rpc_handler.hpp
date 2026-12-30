#pragma once

#include "network/rpc/rpc_types.hpp"
#include "server/head_server/metadata/metadata_types.hpp"

#include <chrono>
#include <cstdint>
#include <functional>
#include <string>
#include <vector>

namespace dfg::head_server {

// Settings for control-plane RPC handling, chunk sizing, and leases.
struct ControlRpcConfig {
    std::string head_id = "head-1";
    uint64_t chunk_size_bytes = 0; // 0 = auto tier policy
    uint64_t small_chunk_size = dfg::protocol::SMALL_CHUNK_SIZE;
    uint64_t large_chunk_size = dfg::protocol::LARGE_CHUNK_SIZE;
    uint64_t large_file_threshold = dfg::protocol::LARGE_FILE_THRESHOLD;
    uint32_t manifest_batch_size = dfg::protocol::DEFAULT_MANIFEST_BATCH_SIZE;
    uint32_t max_parallel_connections = 4;
    uint64_t max_chunk_size = dfg::protocol::MAX_CHUNK_PAYLOAD_LEN;
    std::chrono::seconds verification_lease{300};
    uint32_t heartbeat_interval_ms = 3000;
};

// Response message type and encoded payload returned by handle().
struct ControlRpcResult {
    dfg::protocol::MsgType msg_type = dfg::protocol::MsgType::ERROR_RESP;
    std::vector<uint8_t> payload;
};

// Pure control-plane RPC dispatcher over IMetadataStore.
// Does not touch epoll, sockets, or zero-copy transfer code.
class ControlRpcHandler {
public:
    using EnqueueVerifyFn =
        std::function<bool(const dfg::protocol::Sha512Digest&)>;

    // Stores config, non-owning metadata (must outlive handler), and the
    // verification enqueue callback used by COMPLETE_UPLOAD.
    ControlRpcHandler(ControlRpcConfig config,
                      dfg::metadata::IMetadataStore& metadata,
                      EnqueueVerifyFn enqueue_verify);

    // Returns chunk_size_bytes when non-zero; otherwise picks
    // large_chunk_size for files > large_file_threshold, else
    // small_chunk_size.
    [[nodiscard]] uint64_t
    select_chunk_size(uint64_t file_size_bytes) const noexcept;
    // Decodes and dispatches a control-plane RPC against metadata_. Returns
    // an error response on bad payloads, unavailable metadata, or unknown
    // message types. Aborts verification if enqueue_verify_ fails.
    [[nodiscard]] ControlRpcResult handle(dfg::protocol::MsgType type,
                                          const std::vector<uint8_t>& payload);

private:
    ControlRpcConfig config_;
    dfg::metadata::IMetadataStore& metadata_;
    EnqueueVerifyFn enqueue_verify_;
};

} // namespace dfg::head_server
