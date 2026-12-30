#include "server/head_server/handlers/control_rpc_handler.hpp"

#include "network/rpc/rpc_codec.hpp"

namespace dfg::head_server {
namespace {

using namespace dfg::protocol;

// Builds a ControlRpcResult containing an encoded ErrorPayload.
ControlRpcResult make_error(MsgType msg_type, ErrorCode code,
                            const std::string& message) {
    return {msg_type, encode(ErrorPayload{code, message})};
}

} // namespace

ControlRpcHandler::ControlRpcHandler(ControlRpcConfig config,
                                     dfg::metadata::IMetadataStore& metadata,
                                     EnqueueVerifyFn enqueue_verify)
    : config_(std::move(config)), metadata_(metadata),
      enqueue_verify_(std::move(enqueue_verify)) {
}

uint64_t
ControlRpcHandler::select_chunk_size(uint64_t file_size_bytes) const noexcept {
    if (config_.chunk_size_bytes > 0)
        return config_.chunk_size_bytes;
    return (file_size_bytes > config_.large_file_threshold)
               ? config_.large_chunk_size
               : config_.small_chunk_size;
}

ControlRpcResult
ControlRpcHandler::handle(MsgType type, const std::vector<uint8_t>& payload) {
    if (type == MsgType::PING) {
        return {MsgType::PONG, {}};
    }

    if (type == MsgType::GET_SERVER_CONFIG) {
        GetServerConfigRequest req;
        if (!decode(payload.data(), payload.size(), req)) {
            return make_error(MsgType::ERROR_RESP, ErrorCode::InvalidFrame,
                              "invalid GET_SERVER_CONFIG payload");
        }
        ServerConfigResponse resp{
            select_chunk_size(req.file_size_bytes), config_.manifest_batch_size,
            config_.max_parallel_connections, config_.max_chunk_size};
        return {MsgType::SERVER_CONFIG_RESP, encode(resp)};
    }

    if (!metadata_.is_available()) {
        return make_error(MsgType::METADATA_UNAVAILABLE,
                          ErrorCode::MetadataUnavailable,
                          "shared metadata store unavailable");
    }

    switch (type) {
    case MsgType::HEARTBEAT: {
        HeartbeatRequest req;
        if (!decode(payload.data(), payload.size(), req) ||
            req.node_id.empty()) {
            return make_error(MsgType::ERROR_RESP, ErrorCode::InvalidFrame,
                              "invalid HEARTBEAT payload");
        }
        const bool registered = metadata_.record_node_heartbeat(
            req.node_id, std::chrono::steady_clock::now());
        return {MsgType::HEARTBEAT_ACK,
                encode(HeartbeatResponse{registered,
                                         config_.heartbeat_interval_ms})};
    }

    case MsgType::REGISTER_NODE: {
        RegisterNodeRequest req;
        if (!decode(payload.data(), payload.size(), req) ||
            req.node_id.empty() || req.host.empty() || req.port == 0) {
            return make_error(MsgType::ERROR_RESP, ErrorCode::InvalidMetadata,
                              "invalid REGISTER_NODE request");
        }
        metadata_.register_chunk_server(
            NodeEndpoint{req.node_id, req.host, req.port});
        return {MsgType::REGISTER_NODE_ACK,
                encode(RegisterNodeResponse{true, req.node_id})};
    }

    case MsgType::REGISTER_UPLOAD: {
        RegisterUploadRequest req;
        if (!decode(payload.data(), payload.size(), req)) {
            return make_error(MsgType::ERROR_RESP, ErrorCode::InvalidFrame,
                              "invalid REGISTER_UPLOAD payload");
        }
        const uint64_t expected_chunk_size =
            select_chunk_size(req.file_size_bytes);
        if (req.chunk_size_bytes != expected_chunk_size) {
            return make_error(
                MsgType::ERROR_RESP, ErrorCode::InvalidMetadata,
                "chunk_size_bytes must equal server policy size " +
                    std::to_string(expected_chunk_size) +
                    " for file_size=" + std::to_string(req.file_size_bytes));
        }
        const auto res = metadata_.register_upload(req, config_.head_id);
        if (!res.ok) {
            const MsgType err_type = res.is_filename_conflict
                                         ? MsgType::FILE_ALREADY_EXISTS
                                         : MsgType::ERROR_RESP;
            return make_error(err_type, res.error_code, res.error_message);
        }
        return {MsgType::REGISTER_UPLOAD_ACK, encode(res.response)};
    }

    case MsgType::REGISTER_MANIFEST_PART: {
        RegisterManifestPartRequest req;
        if (!decode(payload.data(), payload.size(), req)) {
            return make_error(MsgType::ERROR_RESP, ErrorCode::InvalidFrame,
                              "invalid REGISTER_MANIFEST_PART payload");
        }
        const auto res = metadata_.register_manifest_part(req);
        if (!res.ok)
            return make_error(MsgType::ERROR_RESP, res.error_code,
                              res.error_message);
        return {MsgType::REGISTER_MANIFEST_PART_ACK, encode(res.response)};
    }

    case MsgType::FINALIZE_MANIFEST: {
        FinalizeManifestRequest req;
        if (!decode(payload.data(), payload.size(), req)) {
            return make_error(MsgType::ERROR_RESP, ErrorCode::InvalidFrame,
                              "invalid FINALIZE_MANIFEST payload");
        }
        const auto res = metadata_.finalize_manifest(req.file_hash);
        if (!res.ok)
            return make_error(MsgType::ERROR_RESP, res.error_code,
                              res.error_message);
        return {MsgType::FINALIZE_MANIFEST_ACK, encode(res.response)};
    }

    case MsgType::GET_UPLOAD_STATUS: {
        GetUploadStatusRequest req;
        if (!decode(payload.data(), payload.size(), req)) {
            return make_error(MsgType::ERROR_RESP, ErrorCode::InvalidFrame,
                              "invalid GET_UPLOAD_STATUS payload");
        }
        const auto status = metadata_.get_upload_status(req.file_hash);
        if (!status.has_value()) {
            return make_error(MsgType::ERROR_RESP, ErrorCode::NotFound,
                              "upload content record not found");
        }
        return {MsgType::UPLOAD_STATUS_RESP, encode(*status)};
    }

    case MsgType::COMPLETE_UPLOAD: {
        CompleteUploadRequest req;
        if (!decode(payload.data(), payload.size(), req)) {
            return make_error(MsgType::ERROR_RESP, ErrorCode::InvalidFrame,
                              "invalid COMPLETE_UPLOAD payload");
        }
        const auto begin_res = metadata_.begin_verification(
            req.file_hash, config_.head_id, config_.verification_lease);
        if (begin_res.status ==
            dfg::metadata::BeginVerificationStatus::NotFound) {
            return make_error(MsgType::ERROR_RESP, ErrorCode::NotFound,
                              begin_res.message);
        }
        if (begin_res.status ==
            dfg::metadata::BeginVerificationStatus::NotReady) {
            return make_error(MsgType::ERROR_RESP,
                              ErrorCode::ManifestIncomplete, begin_res.message);
        }
        if (begin_res.status ==
                dfg::metadata::BeginVerificationStatus::Started &&
            (!enqueue_verify_ || !enqueue_verify_(req.file_hash))) {
            (void)metadata_.abort_verification(req.file_hash, config_.head_id);
            return make_error(MsgType::SERVER_BUSY, ErrorCode::ServerBusy,
                              "verification queue full");
        }
        return {MsgType::COMPLETE_UPLOAD_ACK,
                encode(CompleteUploadResponse{req.file_hash, begin_res.state})};
    }

    case MsgType::GET_METADATA: {
        GetMetadataRequest req;
        if (!decode(payload.data(), payload.size(), req)) {
            return make_error(MsgType::ERROR_RESP, ErrorCode::InvalidFrame,
                              "invalid GET_METADATA payload");
        }
        const auto meta = metadata_.get_file_metadata(req.file_name);
        if (!meta.has_value()) {
            return make_error(MsgType::ERROR_RESP, ErrorCode::NotFound,
                              "committed file not found");
        }
        return {MsgType::METADATA_RESP, encode(*meta)};
    }

    case MsgType::LIST_FILES: {
        ListFilesRequest req;
        if (!decode(payload.data(), payload.size(), req)) {
            return make_error(MsgType::ERROR_RESP, ErrorCode::InvalidFrame,
                              "invalid LIST_FILES payload");
        }
        return {MsgType::LIST_FILES_RESP,
                encode(metadata_.list_committed_files(req.limit, req.cursor))};
    }

    case MsgType::DELETE_FILE: {
        DeleteFileRequest req;
        if (!decode(payload.data(), payload.size(), req)) {
            return make_error(MsgType::ERROR_RESP, ErrorCode::InvalidFrame,
                              "invalid DELETE_FILE payload");
        }
        const auto del = metadata_.delete_filename(req.file_name);
        if (!del.found)
            return make_error(MsgType::ERROR_RESP, ErrorCode::NotFound,
                              "file not found");
        return {
            MsgType::DELETE_ACK,
            encode(DeleteFileResponse{del.normalized_name, del.gc_eligible})};
    }

    default:
        return make_error(MsgType::ERROR_RESP, ErrorCode::InvalidFrame,
                          "unsupported control-plane message: " +
                              msg_type_str(type));
    }
}

} // namespace dfg::head_server
