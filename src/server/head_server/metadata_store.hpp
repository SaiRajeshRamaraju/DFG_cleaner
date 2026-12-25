#pragma once

#include "../../network/rpc.hpp"

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <string>
#include <unordered_map>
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

/**
 * Hook for synchronizing metadata transitions across head servers in the cluster.
 *
 * TODO(redis): Implement `RedisClusterSync` using Redis Pub/Sub or Redis Streams so every
 * head server stays synchronized on chunk-server membership, filename reservations,
 * manifest finalization, replica acceptances, verification leases, and committed state.
 * Also add a bounded in-memory metadata outage backlog (never buffering raw chunk bytes)
 * that drains into Redis after connectivity recovers (File_upload.md Section 10).
 */
class IMetadataSync {
public:
    virtual ~IMetadataSync() = default;

    virtual void on_content_state_changed(const Sha512Digest& file_hash, ContentState new_state) = 0;
    virtual void on_chunk_accepted(const Sha512Digest& file_hash, uint64_t chunk_index) = 0;
    virtual void on_node_registered(const NodeEndpoint& node) = 0;
};

class NoopMetadataSync final : public IMetadataSync {
public:
    void on_content_state_changed(const Sha512Digest&, ContentState) override {}
    void on_chunk_accepted(const Sha512Digest&, uint64_t) override {}
    void on_node_registered(const NodeEndpoint&) override {}
};

// TODO(redis): Implement `RedisMetadataStore : public IMetadataStore` backed by Redis
// (e.g., hiredis/redis++ with atomic Lua scripts / WATCH-MULTI-EXEC transactions for
// filename uniqueness, one-uploader-per-SHA-512 election, manifest immutability,
// verification leases, and GC-safe dedup alias creation).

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

/**
 * Thread-safe control-plane metadata contract.
 *        Implementations perform short atomic transitions only; callers must never
 *        hold transactions open across network streaming or whole-file SHA-512 hashing.
 */
class IMetadataStore {
public:
    virtual ~IMetadataStore() = default;

    [[nodiscard]] virtual bool is_available() const noexcept = 0;

    virtual void register_chunk_server(const NodeEndpoint& node) = 0;
    [[nodiscard]] virtual std::vector<NodeEndpoint> list_chunk_servers() const = 0;

    [[nodiscard]] virtual RegisterUploadResult register_upload(
        const RegisterUploadRequest& req,
        const std::string& head_server_id) = 0;

    [[nodiscard]] virtual ManifestPartResult register_manifest_part(
        const RegisterManifestPartRequest& req) = 0;

    [[nodiscard]] virtual FinalizeManifestResult finalize_manifest(
        const Sha512Digest& file_hash) = 0;

    [[nodiscard]] virtual ChunkTransferPlan get_chunk_transfer_plan(
        const Sha512Digest& file_hash,
        uint64_t chunk_index,
        std::size_t required_replicas) = 0;

    [[nodiscard]] virtual RecordReplicaResult record_replica_accepted(
        const Sha512Digest& file_hash,
        uint64_t chunk_index,
        const std::string& node_id,
        std::size_t required_replicas) = 0;

    [[nodiscard]] virtual std::optional<UploadStatusResponse> get_upload_status(
        const Sha512Digest& file_hash) const = 0;

    [[nodiscard]] virtual BeginVerificationResult begin_verification(
        const Sha512Digest& file_hash,
        const std::string& owner_head_id,
        std::chrono::seconds lease_duration) = 0;

    [[nodiscard]] virtual std::optional<VerificationPlan> get_verification_plan(
        const Sha512Digest& file_hash) const = 0;

    virtual bool commit_verified_content(
        const Sha512Digest& file_hash,
        const std::string& owner_head_id) = 0;

    virtual bool mark_verification_failed(
        const Sha512Digest& file_hash,
        const std::string& owner_head_id,
        const std::string& reason) = 0;

    [[nodiscard]] virtual std::optional<MetadataResponse> get_file_metadata(
        const std::string& file_name) const = 0;

    [[nodiscard]] virtual ListFilesResponse list_committed_files(
        uint32_t limit,
        const std::string& cursor) const = 0;

    [[nodiscard]] virtual DeleteFileResult delete_filename(
        const std::string& file_name) = 0;
};

/**
 * Validates and normalizes a global namespace filename.
 *        Rejects empty names, control chars, backslashes, leading/trailing slashes,
 *        duplicate slashes, and `.` / `..` path traversal segments.
 */
[[nodiscard]] std::optional<std::string> normalize_filename(std::string_view raw_name);

/**
 * Single-node in-memory implementation of `IMetadataStore` enforcing all
 *        invariants in `Notes/data_flow/File_upload.md`.
 *
 * TODO(redis): Replace or back with `RedisMetadataStore` for durable, multi-head
 * cluster deployments.
 */
class InMemoryMetadataStore final : public IMetadataStore {
public:
    explicit InMemoryMetadataStore(
        std::shared_ptr<IMetadataSync> sync = std::make_shared<NoopMetadataSync>());

    [[nodiscard]] bool is_available() const noexcept override { return true; }

    void register_chunk_server(const NodeEndpoint& node) override;
    [[nodiscard]] std::vector<NodeEndpoint> list_chunk_servers() const override;

    [[nodiscard]] RegisterUploadResult register_upload(
        const RegisterUploadRequest& req,
        const std::string& head_server_id) override;

    [[nodiscard]] ManifestPartResult register_manifest_part(
        const RegisterManifestPartRequest& req) override;

    [[nodiscard]] FinalizeManifestResult finalize_manifest(
        const Sha512Digest& file_hash) override;

    [[nodiscard]] ChunkTransferPlan get_chunk_transfer_plan(
        const Sha512Digest& file_hash,
        uint64_t chunk_index,
        std::size_t required_replicas) override;

    [[nodiscard]] RecordReplicaResult record_replica_accepted(
        const Sha512Digest& file_hash,
        uint64_t chunk_index,
        const std::string& node_id,
        std::size_t required_replicas) override;

    [[nodiscard]] std::optional<UploadStatusResponse> get_upload_status(
        const Sha512Digest& file_hash) const override;

    [[nodiscard]] BeginVerificationResult begin_verification(
        const Sha512Digest& file_hash,
        const std::string& owner_head_id,
        std::chrono::seconds lease_duration) override;

    [[nodiscard]] std::optional<VerificationPlan> get_verification_plan(
        const Sha512Digest& file_hash) const override;

    bool commit_verified_content(
        const Sha512Digest& file_hash,
        const std::string& owner_head_id) override;

    bool mark_verification_failed(
        const Sha512Digest& file_hash,
        const std::string& owner_head_id,
        const std::string& reason) override;

    [[nodiscard]] std::optional<MetadataResponse> get_file_metadata(
        const std::string& file_name) const override;

    [[nodiscard]] ListFilesResponse list_committed_files(
        uint32_t limit,
        const std::string& cursor) const override;

    [[nodiscard]] DeleteFileResult delete_filename(
        const std::string& file_name) override;

private:
    struct ChunkRecord {
        bool manifest_present = false;
        Sha256Digest expected_sha256{};
        uint64_t expected_size = 0;
        bool accepted = false;
        std::set<std::string> accepted_replicas; // stable node_ids
    };

    struct ContentRecord {
        Sha512Digest file_hash{};
        uint64_t file_size_bytes = 0;
        uint64_t chunk_size_bytes = 0;
        uint64_t chunk_count = 0;
        ContentState state = ContentState::RegisteringManifest;
        bool manifest_sealed = false;
        uint64_t manifest_present_count = 0;
        uint64_t accepted_chunk_count = 0;
        std::string assigned_head_id;
        std::string verification_owner;
        std::chrono::steady_clock::time_point verification_lease_until{};
        std::string failure_reason;
        std::set<std::string> aliases;
        std::vector<ChunkRecord> chunks;
    };

    static uint64_t expected_chunk_size(const ContentRecord& rec, uint64_t chunk_index) noexcept;
    static std::vector<ChunkRange> build_missing_manifest_ranges(const ContentRecord& rec);
    static std::vector<ChunkRange> build_missing_chunk_ranges(const ContentRecord& rec);
    std::vector<NodeEndpoint> select_replica_nodes_locked(const ContentRecord& rec,
                                                          uint64_t chunk_index,
                                                          std::size_t count) const;

    mutable std::mutex mutex_;
    std::shared_ptr<IMetadataSync> sync_;
    std::unordered_map<std::string, NodeEndpoint> nodes_;
    std::unordered_map<std::string, ContentRecord> contents_; // keyed by hex SHA-512
    std::unordered_map<std::string, std::string> filenames_;  // normalized name -> hex SHA-512
};

} // namespace dfg::metadata
