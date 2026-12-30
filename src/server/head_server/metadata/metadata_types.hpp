#pragma once

#include "network/rpc/rpc_types.hpp"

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
    // Called after a content record transitions to new_state.
    virtual void on_content_state_changed(const Sha512Digest& file_hash,
                                          ContentState new_state) = 0;
    // Called once a chunk first meets the required replica count.
    virtual void on_chunk_accepted(const Sha512Digest& file_hash,
                                   uint64_t chunk_index) = 0;
    // Called after a chunk server endpoint is registered.
    virtual void on_node_registered(const NodeEndpoint& node) = 0;
};

// Default no-op sync hook for single-node or unsynchronized stores.
class NoopMetadataSync final : public IMetadataSync {
public:
    void on_content_state_changed(const Sha512Digest&, ContentState) override {}
    void on_chunk_accepted(const Sha512Digest&, uint64_t) override {}
    void on_node_registered(const NodeEndpoint&) override {}
};

// TODO(redis): Implement RedisMetadataStore : public IMetadataStore backed by
// Redis (hiredis/redis++ with atomic Lua scripts / WATCH-MULTI-EXEC
// transactions).

// Result of register_upload; is_filename_conflict signals
// FILE_ALREADY_EXISTS.
struct RegisterUploadResult {
    bool ok = false;
    bool is_filename_conflict = false;
    ErrorCode error_code = ErrorCode::Ok;
    std::string error_message;
    RegisterUploadResponse response;
};

// Result of register_manifest_part with updated manifest counts on success.
struct ManifestPartResult {
    bool ok = false;
    ErrorCode error_code = ErrorCode::Ok;
    std::string error_message;
    RegisterManifestPartResponse response;
};

// Result of finalize_manifest with finalized content state on success.
struct FinalizeManifestResult {
    bool ok = false;
    ErrorCode error_code = ErrorCode::Ok;
    std::string error_message;
    FinalizeManifestResponse response;
};

// Precomputed chunk validation data and target replicas for UPLOAD_CHUNK.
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

// Result of record_replica_accepted reporting chunk acceptance quorum.
struct RecordReplicaResult {
    bool ok = false;
    bool chunk_accepted = false;
    uint32_t accepted_replica_count = 0;
    ErrorCode error_code = ErrorCode::Ok;
    std::string error_message;
};

// Transition outcome codes returned by begin_verification.
enum class BeginVerificationStatus {
    Started,
    AlreadyVerifying,
    AlreadyCommitted,
    NotReady,
    NotFound,
    VerificationFailed
};

// Result of begin_verification with current state and optional reason.
struct BeginVerificationResult {
    BeginVerificationStatus status = BeginVerificationStatus::NotFound;
    ContentState state = ContentState::RegisteringManifest;
    std::string message;
};

// Expected chunk metadata and ordered replicas for verification.
struct VerificationChunkPlan {
    uint64_t chunk_index = 0;
    uint64_t expected_size = 0;
    Sha256Digest expected_sha256{};
    std::vector<NodeEndpoint> replicas;
};

// Ordered per-chunk expectations for whole-file SHA-512 verification.
struct VerificationPlan {
    Sha512Digest file_hash{};
    uint64_t file_size_bytes = 0;
    uint64_t chunk_size_bytes = 0;
    std::vector<VerificationChunkPlan> chunks;
};

// Result of delete_filename with normalized path and GC eligibility.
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

    // Returns whether the metadata backend is currently reachable.
    [[nodiscard]] virtual bool is_available() const noexcept = 0;
    // Registers or refreshes a chunk server endpoint and marks it healthy.
    virtual void register_chunk_server(const NodeEndpoint& node) = 0;
    // Updates the node's heartbeat timestamp; returns false if node_id is not
    // registered so the caller can re-register.
    // TODO(redis): Back with SET node:<id>:hb 1 PX <ttl_ms> in Redis.
    virtual bool
    record_node_heartbeat(const std::string& node_id,
                          std::chrono::steady_clock::time_point now) = 0;
    // Sets the heartbeat expiry window; values <= 0 disable expiry.
    virtual void
    set_node_heartbeat_timeout(std::chrono::milliseconds timeout) = 0;
    // Returns currently healthy registered chunk server endpoints.
    [[nodiscard]] virtual std::vector<NodeEndpoint>
    list_chunk_servers() const = 0;
    // Reserves a filename and content record (creating, resuming, or
    // deduplicating). Sets is_filename_conflict on name/hash collisions.
    [[nodiscard]] virtual RegisterUploadResult
    register_upload(const RegisterUploadRequest& req,
                    const std::string& head_server_id) = 0;
    // Stores a batch of chunk SHA-256 hashes; idempotent for matching hashes,
    // rejects out-of-bounds batches or conflicting hashes.
    [[nodiscard]] virtual ManifestPartResult
    register_manifest_part(const RegisterManifestPartRequest& req) = 0;
    // Seals the manifest and moves to ReadyForUpload once complete;
    // idempotent if already sealed.
    [[nodiscard]] virtual FinalizeManifestResult
    finalize_manifest(const Sha512Digest& file_hash) = 0;
    // Checks upload readiness and returns expected chunk metadata plus
    // target replicas (or already_accepted on idempotent retry).
    [[nodiscard]] virtual ChunkTransferPlan
    get_chunk_transfer_plan(const Sha512Digest& file_hash, uint64_t chunk_index,
                            std::size_t required_replicas) = 0;
    // Records node_id as holding a verified replica; marks the chunk accepted
    // once required_replicas distinct nodes have accepted it.
    [[nodiscard]] virtual RecordReplicaResult
    record_replica_accepted(const Sha512Digest& file_hash, uint64_t chunk_index,
                            const std::string& node_id,
                            std::size_t required_replicas) = 0;
    // Returns upload progress and missing ranges, or nullopt if unknown.
    [[nodiscard]] virtual std::optional<UploadStatusResponse>
    get_upload_status(const Sha512Digest& file_hash) const = 0;
    // Acquires a time-bounded verification lease for owner_head_id once all
    // chunks are accepted, or reports why verification cannot start.
    [[nodiscard]] virtual BeginVerificationResult
    begin_verification(const Sha512Digest& file_hash,
                       const std::string& owner_head_id,
                       std::chrono::seconds lease_duration) = 0;
    // Returns ordered chunk expectations and replicas (healthy first), or
    // nullopt if unknown.
    [[nodiscard]] virtual std::optional<VerificationPlan>
    get_verification_plan(const Sha512Digest& file_hash) const = 0;
    // Transitions Verifying -> Committed (or GcEligible if unlinked) if
    // owner_head_id holds the lease; returns false otherwise.
    virtual bool commit_verified_content(const Sha512Digest& file_hash,
                                         const std::string& owner_head_id) = 0;
    // Releases owner_head_id's verification lease and reverts state for
    // retry (or GcEligible if unlinked); returns false otherwise.
    virtual bool abort_verification(const Sha512Digest& file_hash,
                                    const std::string& owner_head_id) = 0;
    // Releases owner_head_id's verification lease and marks the content
    // VerificationFailed (or GcEligible if unlinked); returns false
    // otherwise.
    virtual bool mark_verification_failed(const Sha512Digest& file_hash,
                                          const std::string& owner_head_id,
                                          const std::string& reason) = 0;
    // Returns committed metadata and replicas (healthy first), or nullopt if
    // invalid, missing, or not committed.
    [[nodiscard]] virtual std::optional<MetadataResponse>
    get_file_metadata(const std::string& file_name) const = 0;
    // Lists up to limit committed files strictly after cursor in sorted
    // order, setting next_cursor when more entries remain.
    [[nodiscard]] virtual ListFilesResponse
    list_committed_files(uint32_t limit, const std::string& cursor) const = 0;
    // Unlinks file_name; marks content GcEligible if no aliases remain and
    // verification is not active.
    [[nodiscard]] virtual DeleteFileResult
    delete_filename(const std::string& file_name) = 0;
};

// Validates a relative slash-separated filename (no empty, ".", "..",
// leading/trailing "/", "\\", NUL, or control chars). Returns nullopt if
// invalid or over length limit.
[[nodiscard]] std::optional<std::string>
normalize_filename(std::string_view raw_name);

} // namespace dfg::metadata
