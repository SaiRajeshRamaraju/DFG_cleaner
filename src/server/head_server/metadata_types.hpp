#pragma once

#include "../../network/rpc_types.hpp"

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

namespace dfg::metadata {

using dfg::protocol::ChunkRange;
using dfg::protocol::ContentState;
using dfg::protocol::ErrorCode;
using dfg::protocol::FinalizeManifestResponse;
using dfg::protocol::ListFilesResponse;
using dfg::protocol::MetadataResponse;
using dfg::protocol::NodeEndpoint;
using dfg::protocol::RegisterManifestPartRequest;
using dfg::protocol::RegisterManifestPartResponse;
using dfg::protocol::RegisterOutcome;
using dfg::protocol::RegisterUploadRequest;
using dfg::protocol::RegisterUploadResponse;
using dfg::protocol::Sha256Digest;
using dfg::protocol::Sha512Digest;
using dfg::protocol::UploadStatusResponse;

// Hook for synchronizing metadata transitions across head servers in the
// cluster.
//
// TODO(redis): Implement RedisClusterSync using Redis Pub/Sub or Redis Streams
// so every head server stays synchronized on chunk-server membership, filename
// reservations, manifest finalization, replica acceptances, verification
// leases, and committed state. Also add a bounded in-memory metadata outage
// backlog (never buffering raw chunk bytes) that drains into Redis after
// connectivity recovers (File_upload.md Section 10).
class IMetadataSync {
public:
    virtual ~IMetadataSync() = default;
    virtual void on_content_state_changed(const Sha512Digest& file_hash,
                                          ContentState new_state) = 0;
    virtual void on_chunk_accepted(const Sha512Digest& file_hash,
                                   uint64_t chunk_index) = 0;
    virtual void on_node_registered(const NodeEndpoint& node) = 0;
};

class NoopMetadataSync final : public IMetadataSync {
public:
    void on_content_state_changed(const Sha512Digest&, ContentState) override {}
    void on_chunk_accepted(const Sha512Digest&, uint64_t) override {}
    void on_node_registered(const NodeEndpoint&) override {}
};

// TODO(redis): Implement RedisMetadataStore : public IMetadataStore backed by
// Redis (hiredis/redis++ with atomic Lua scripts / WATCH-MULTI-EXEC
// transactions).

struct RegisterUploadResult {
    bool ok = false;
    bool is_filename_conflict = false;
    ErrorCode error_code = ErrorCode::Ok;
    std::string error_message;
    RegisterUploadResponse response;
};

struct ManifestPartResult {
    bool ok = false;
    ErrorCode error_code = ErrorCode::Ok;
    std::string error_message;
    RegisterManifestPartResponse response;
};

struct FinalizeManifestResult {
    bool ok = false;
    ErrorCode error_code = ErrorCode::Ok;
    std::string error_message;
    FinalizeManifestResponse response;
};

struct ChunkTransferPlan {
    bool ok = false;
    bool already_accepted = false;
    ErrorCode error_code = ErrorCode::Ok;
    std::string error_message;
    uint64_t file_size_bytes = 0;
    uint64_t expected_size = 0;
    Sha256Digest expected_sha256{};
    std::vector<NodeEndpoint> accepted_replicas;
    std::vector<NodeEndpoint> target_replicas;
};

struct RecordReplicaResult {
    bool ok = false;
    bool chunk_accepted = false;
    uint32_t accepted_replica_count = 0;
    ErrorCode error_code = ErrorCode::Ok;
    std::string error_message;
};

enum class BeginVerificationStatus {
    Started,
    AlreadyVerifying,
    AlreadyCommitted,
    NotReady,
    NotFound,
    VerificationFailed
};

struct BeginVerificationResult {
    BeginVerificationStatus status = BeginVerificationStatus::NotFound;
    ContentState state = ContentState::RegisteringManifest;
    std::string message;
};

struct VerificationChunkPlan {
    uint64_t chunk_index = 0;
    uint64_t expected_size = 0;
    Sha256Digest expected_sha256{};
    std::vector<NodeEndpoint> replicas;
};

struct VerificationPlan {
    Sha512Digest file_hash{};
    uint64_t file_size_bytes = 0;
    uint64_t chunk_size_bytes = 0;
    std::vector<VerificationChunkPlan> chunks;
};

struct DeleteFileResult {
    bool found = false;
    std::string normalized_name;
    bool gc_eligible = false;
};

// Thread-safe control-plane metadata contract.
// Implementations perform short atomic transitions only; callers must never
// hold transactions open across network streaming or whole-file SHA-512
// hashing.
class IMetadataStore {
public:
    virtual ~IMetadataStore() = default;

    [[nodiscard]] virtual bool is_available() const noexcept = 0;
    virtual void register_chunk_server(const NodeEndpoint& node) = 0;
    // Updates the node's heartbeat timestamp; returns false if node_id is not
    // registered so the caller can re-register.
    // TODO(redis): Back with SET node:<id>:hb 1 PX <ttl_ms> in Redis.
    virtual bool
    record_node_heartbeat(const std::string& node_id,
                          std::chrono::steady_clock::time_point now) = 0;
    virtual void
    set_node_heartbeat_timeout(std::chrono::milliseconds timeout) = 0;
    [[nodiscard]] virtual std::vector<NodeEndpoint>
    list_chunk_servers() const = 0;
    [[nodiscard]] virtual RegisterUploadResult
    register_upload(const RegisterUploadRequest& req,
                    const std::string& head_server_id) = 0;
    [[nodiscard]] virtual ManifestPartResult
    register_manifest_part(const RegisterManifestPartRequest& req) = 0;
    [[nodiscard]] virtual FinalizeManifestResult
    finalize_manifest(const Sha512Digest& file_hash) = 0;
    [[nodiscard]] virtual ChunkTransferPlan
    get_chunk_transfer_plan(const Sha512Digest& file_hash, uint64_t chunk_index,
                            std::size_t required_replicas) = 0;
    [[nodiscard]] virtual RecordReplicaResult
    record_replica_accepted(const Sha512Digest& file_hash, uint64_t chunk_index,
                            const std::string& node_id,
                            std::size_t required_replicas) = 0;
    [[nodiscard]] virtual std::optional<UploadStatusResponse>
    get_upload_status(const Sha512Digest& file_hash) const = 0;
    [[nodiscard]] virtual BeginVerificationResult
    begin_verification(const Sha512Digest& file_hash,
                       const std::string& owner_head_id,
                       std::chrono::seconds lease_duration) = 0;
    [[nodiscard]] virtual std::optional<VerificationPlan>
    get_verification_plan(const Sha512Digest& file_hash) const = 0;
    virtual bool commit_verified_content(const Sha512Digest& file_hash,
                                         const std::string& owner_head_id) = 0;
    virtual bool abort_verification(const Sha512Digest& file_hash,
                                    const std::string& owner_head_id) = 0;
    virtual bool mark_verification_failed(const Sha512Digest& file_hash,
                                          const std::string& owner_head_id,
                                          const std::string& reason) = 0;
    [[nodiscard]] virtual std::optional<MetadataResponse>
    get_file_metadata(const std::string& file_name) const = 0;
    [[nodiscard]] virtual ListFilesResponse
    list_committed_files(uint32_t limit, const std::string& cursor) const = 0;
    [[nodiscard]] virtual DeleteFileResult
    delete_filename(const std::string& file_name) = 0;
};

// Validates and normalizes a global namespace filename.
[[nodiscard]] std::optional<std::string>
normalize_filename(std::string_view raw_name);

} // namespace dfg::metadata
