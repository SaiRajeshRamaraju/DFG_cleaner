#pragma once

#include "server/head_server/metadata/metadata_types.hpp"

#include <memory>
#include <mutex>
#include <set>
#include <unordered_map>

namespace dfg::metadata {

// Single-node in-memory implementation of IMetadataStore enforcing all
// invariants in Notes/data_flow/File_upload.md.
// All public methods synchronize via mutex_; sync_ callbacks run unlocked.
//
// TODO(redis): Replace or back with RedisMetadataStore for durable, multi-head
// clusters.
class InMemoryMetadataStore final : public IMetadataStore {
public:
    // Uses sync for transition hooks (defaults to NoopMetadataSync if null).
    explicit InMemoryMetadataStore(std::shared_ptr<IMetadataSync> sync =
                                       std::make_shared<NoopMetadataSync>());

    // Always true; state lives in process memory.
    [[nodiscard]] bool is_available() const noexcept override { return true; }

    // Ignores endpoints with empty node_id/host or port 0; notifies sync_.
    void register_chunk_server(const NodeEndpoint& node) override;
    // Updates last_seen for an existing node_id; returns false if missing.
    bool
    record_node_heartbeat(const std::string& node_id,
                          std::chrono::steady_clock::time_point now) override;
    // Stores timeout clamped to 0 (disabled) when non-positive.
    void set_node_heartbeat_timeout(std::chrono::milliseconds timeout) override;
    // Returns endpoints whose heartbeat has not expired.
    [[nodiscard]] std::vector<NodeEndpoint> list_chunk_servers() const override;

    // Enforces SHA-512/SHA-256 and MAX_CHUNKS_PER_FILE limits.
    [[nodiscard]] RegisterUploadResult
    register_upload(const RegisterUploadRequest& req,
                    const std::string& head_server_id) override;
    // Validates bounds and immutability of sealed manifests under mutex_.
    [[nodiscard]] ManifestPartResult
    register_manifest_part(const RegisterManifestPartRequest& req) override;
    // Seals manifest once all chunk hashes are present; notifies sync_.
    [[nodiscard]] FinalizeManifestResult
    finalize_manifest(const Sha512Digest& file_hash) override;
    // Selects healthy round-robin replicas; errors if fewer than required.
    [[nodiscard]] ChunkTransferPlan
    get_chunk_transfer_plan(const Sha512Digest& file_hash, uint64_t chunk_index,
                            std::size_t required_replicas) override;
    // Moves ReadyForUpload to Uploading on first replica; notifies sync_
    // once required_replicas is reached.
    [[nodiscard]] RecordReplicaResult
    record_replica_accepted(const Sha512Digest& file_hash, uint64_t chunk_index,
                            const std::string& node_id,
                            std::size_t required_replicas) override;
    // Builds missing manifest and chunk ranges for file_hash.
    [[nodiscard]] std::optional<UploadStatusResponse>
    get_upload_status(const Sha512Digest& file_hash) const override;
    // Grants or renews expired verification lease; notifies sync_ on start.
    [[nodiscard]] BeginVerificationResult
    begin_verification(const Sha512Digest& file_hash,
                       const std::string& owner_head_id,
                       std::chrono::seconds lease_duration) override;
    // Orders healthy replicas before stale ones for each chunk.
    [[nodiscard]] std::optional<VerificationPlan>
    get_verification_plan(const Sha512Digest& file_hash) const override;
    // Commits only when owner_head_id holds the active lease; notifies sync_.
    bool commit_verified_content(const Sha512Digest& file_hash,
                                 const std::string& owner_head_id) override;
    // Reverts to ReadyForUpload (empty file), Uploading, or GcEligible.
    bool abort_verification(const Sha512Digest& file_hash,
                            const std::string& owner_head_id) override;
    // Records failure_reason if owner_head_id holds the active lease.
    bool mark_verification_failed(const Sha512Digest& file_hash,
                                  const std::string& owner_head_id,
                                  const std::string& reason) override;
    // Returns committed metadata with healthy replicas ordered first.
    [[nodiscard]] std::optional<MetadataResponse>
    get_file_metadata(const std::string& file_name) const override;
    // Defaults limit=0 to 40 and caps at 1000; sorted lexicographically.
    [[nodiscard]] ListFilesResponse
    list_committed_files(uint32_t limit,
                         const std::string& cursor) const override;
    // Erases alias and marks GcEligible if last alias and not verifying.
    [[nodiscard]] DeleteFileResult
    delete_filename(const std::string& file_name) override;

private:
    // Per-chunk manifest digest, expected byte size, and accepted replicas.
    struct ChunkRecord {
        bool manifest_present = false;
        Sha256Digest expected_sha256{};
        uint64_t expected_size = 0;
        bool accepted = false;
        std::set<std::string> accepted_replicas;
    };

    // Per-SHA-512 content state, lease ownership, aliases, and chunk table.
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

    // Registered chunk-server endpoint with its last heartbeat time.
    struct NodeEntry {
        NodeEndpoint endpoint;
        std::chrono::steady_clock::time_point last_seen{};
    };

    // True if heartbeat expiry is disabled or entry is within timeout.
    // Caller must hold mutex_.
    bool is_node_healthy_locked(
        const NodeEntry& entry,
        std::chrono::steady_clock::time_point now) const noexcept;
    // Expected byte length for chunk_index (last chunk holds remainder).
    static uint64_t expected_chunk_size(const ContentRecord& rec,
                                        uint64_t chunk_index) noexcept;
    // Groups chunk indices missing manifest digests into contiguous ranges.
    static std::vector<ChunkRange>
    build_missing_manifest_ranges(const ContentRecord& rec);
    // Groups unaccepted chunk indices into contiguous ranges.
    static std::vector<ChunkRange>
    build_missing_chunk_ranges(const ContentRecord& rec);
    // Picks up to count healthy nodes sorted by node_id, rotated by
    // (file_hash[0] + chunk_index). Caller must hold mutex_.
    std::vector<NodeEndpoint> select_replica_nodes_locked(
        const ContentRecord& rec, uint64_t chunk_index, std::size_t count,
        std::chrono::steady_clock::time_point now) const;

    mutable std::mutex mutex_;
    std::shared_ptr<IMetadataSync> sync_;
    std::chrono::milliseconds node_heartbeat_timeout_{0};
    std::unordered_map<std::string, NodeEntry> nodes_;
    std::unordered_map<std::string, ContentRecord> contents_;
    std::unordered_map<std::string, std::string> filenames_;
};

} // namespace dfg::metadata
