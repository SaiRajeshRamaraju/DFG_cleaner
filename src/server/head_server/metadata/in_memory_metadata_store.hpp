#pragma once

#include "server/head_server/metadata/metadata_types.hpp"

#include <memory>
#include <mutex>
#include <set>
#include <unordered_map>

namespace dfg::metadata {

// Single-node in-memory implementation of IMetadataStore enforcing all
// invariants in Notes/data_flow/File_upload.md.
//
// TODO(redis): Replace or back with RedisMetadataStore for durable, multi-head
// clusters.
class InMemoryMetadataStore final : public IMetadataStore {
public:
    explicit InMemoryMetadataStore(std::shared_ptr<IMetadataSync> sync =
                                       std::make_shared<NoopMetadataSync>());

    [[nodiscard]] bool is_available() const noexcept override { return true; }

    void register_chunk_server(const NodeEndpoint& node) override;
    bool
    record_node_heartbeat(const std::string& node_id,
                          std::chrono::steady_clock::time_point now) override;
    void set_node_heartbeat_timeout(std::chrono::milliseconds timeout) override;
    [[nodiscard]] std::vector<NodeEndpoint> list_chunk_servers() const override;

    [[nodiscard]] RegisterUploadResult
    register_upload(const RegisterUploadRequest& req,
                    const std::string& head_server_id) override;
    [[nodiscard]] ManifestPartResult
    register_manifest_part(const RegisterManifestPartRequest& req) override;
    [[nodiscard]] FinalizeManifestResult
    finalize_manifest(const Sha512Digest& file_hash) override;
    [[nodiscard]] ChunkTransferPlan
    get_chunk_transfer_plan(const Sha512Digest& file_hash, uint64_t chunk_index,
                            std::size_t required_replicas) override;
    [[nodiscard]] RecordReplicaResult
    record_replica_accepted(const Sha512Digest& file_hash, uint64_t chunk_index,
                            const std::string& node_id,
                            std::size_t required_replicas) override;
    [[nodiscard]] std::optional<UploadStatusResponse>
    get_upload_status(const Sha512Digest& file_hash) const override;
    [[nodiscard]] BeginVerificationResult
    begin_verification(const Sha512Digest& file_hash,
                       const std::string& owner_head_id,
                       std::chrono::seconds lease_duration) override;
    [[nodiscard]] std::optional<VerificationPlan>
    get_verification_plan(const Sha512Digest& file_hash) const override;
    bool commit_verified_content(const Sha512Digest& file_hash,
                                 const std::string& owner_head_id) override;
    bool abort_verification(const Sha512Digest& file_hash,
                            const std::string& owner_head_id) override;
    bool mark_verification_failed(const Sha512Digest& file_hash,
                                  const std::string& owner_head_id,
                                  const std::string& reason) override;
    [[nodiscard]] std::optional<MetadataResponse>
    get_file_metadata(const std::string& file_name) const override;
    [[nodiscard]] ListFilesResponse
    list_committed_files(uint32_t limit,
                         const std::string& cursor) const override;
    [[nodiscard]] DeleteFileResult
    delete_filename(const std::string& file_name) override;

private:
    struct ChunkRecord {
        bool manifest_present = false;
        Sha256Digest expected_sha256{};
        uint64_t expected_size = 0;
        bool accepted = false;
        std::set<std::string> accepted_replicas;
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

    struct NodeEntry {
        NodeEndpoint endpoint;
        std::chrono::steady_clock::time_point last_seen{};
    };

    bool is_node_healthy_locked(
        const NodeEntry& entry,
        std::chrono::steady_clock::time_point now) const noexcept;
    static uint64_t expected_chunk_size(const ContentRecord& rec,
                                        uint64_t chunk_index) noexcept;
    static std::vector<ChunkRange>
    build_missing_manifest_ranges(const ContentRecord& rec);
    static std::vector<ChunkRange>
    build_missing_chunk_ranges(const ContentRecord& rec);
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
