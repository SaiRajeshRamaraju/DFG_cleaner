#include "server/head_server/metadata/in_memory_metadata_store.hpp"

#include "network/rpc/rpc_codec.hpp"

#include <algorithm>
#include <map>

namespace dfg::metadata {
namespace {

// Hex-encodes a SHA-512 digest for contents_ map lookup.
std::string hash_key(const Sha512Digest& h) {
    return dfg::crypto::digest_to_hex(h);
}

// Groups consecutive indices in [0, total) matching is_missing into
// [start, count) ChunkRange spans.
template <typename Predicate>
std::vector<ChunkRange> collect_ranges(std::size_t total,
                                       Predicate is_missing) {
    std::vector<ChunkRange> ranges;
    for (std::size_t i = 0; i < total;) {
        if (!is_missing(i)) {
            ++i;
            continue;
        }
        const std::size_t start = i;
        while (i < total && is_missing(i))
            ++i;
        ranges.push_back(ChunkRange{static_cast<uint64_t>(start),
                                    static_cast<uint64_t>(i - start)});
    }
    return ranges;
}

} // namespace

std::vector<ChunkRange>
InMemoryMetadataStore::build_missing_manifest_ranges(const ContentRecord& rec) {
    return collect_ranges(rec.chunks.size(), [&](std::size_t i) {
        return !rec.chunks[i].manifest_present;
    });
}

std::vector<ChunkRange>
InMemoryMetadataStore::build_missing_chunk_ranges(const ContentRecord& rec) {
    return collect_ranges(rec.chunks.size(), [&](std::size_t i) {
        return !rec.chunks[i].accepted;
    });
}

bool InMemoryMetadataStore::is_node_healthy_locked(
    const NodeEntry& entry,
    std::chrono::steady_clock::time_point now) const noexcept {
    if (node_heartbeat_timeout_.count() <= 0)
        return true;
    return (now - entry.last_seen) <= node_heartbeat_timeout_;
}

std::vector<NodeEndpoint> InMemoryMetadataStore::select_replica_nodes_locked(
    const ContentRecord& rec, uint64_t chunk_index, std::size_t count,
    std::chrono::steady_clock::time_point now) const {
    if (nodes_.empty() || count == 0)
        return {};
    std::vector<NodeEndpoint> sorted;
    sorted.reserve(nodes_.size());
    for (const auto& [_, entry] : nodes_) {
        if (is_node_healthy_locked(entry, now))
            sorted.push_back(entry.endpoint);
    }
    if (sorted.empty())
        return {};
    std::sort(sorted.begin(), sorted.end(),
              [](const NodeEndpoint& a, const NodeEndpoint& b) {
                  return a.node_id < b.node_id;
              });
    const std::size_t n = sorted.size();
    const std::size_t take = std::min(count, n);
    const std::size_t offset = (static_cast<std::size_t>(rec.file_hash[0]) +
                                static_cast<std::size_t>(chunk_index)) %
                               n;
    std::vector<NodeEndpoint> picked;
    picked.reserve(take);
    for (std::size_t i = 0; i < take; ++i)
        picked.push_back(sorted[(offset + i) % n]);
    return picked;
}

std::vector<NodeEndpoint> InMemoryMetadataStore::list_chunk_servers() const {
    const auto now = std::chrono::steady_clock::now();
    std::lock_guard<std::mutex> lock(mutex_);
    std::vector<NodeEndpoint> out;
    out.reserve(nodes_.size());
    for (const auto& [_, entry] : nodes_) {
        if (is_node_healthy_locked(entry, now))
            out.push_back(entry.endpoint);
    }
    return out;
}

ChunkTransferPlan
InMemoryMetadataStore::get_chunk_transfer_plan(const Sha512Digest& file_hash,
                                               uint64_t chunk_index,
                                               std::size_t required_replicas) {
    const std::string key = hash_key(file_hash);
    std::lock_guard<std::mutex> lock(mutex_);
    auto it = contents_.find(key);
    if (it == contents_.end())
        return {false,
                false,
                ErrorCode::NotFound,
                "content record not found",
                0,
                0,
                {},
                {},
                {}};

    const ContentRecord& rec = it->second;
    if (rec.state == ContentState::VerificationFailed ||
        rec.state == ContentState::Expired ||
        rec.state == ContentState::GcEligible ||
        rec.state == ContentState::Deleting ||
        rec.state == ContentState::Deleted) {
        return {false,
                false,
                ErrorCode::Conflict,
                "content is not accepting uploads (state=" +
                    dfg::protocol::content_state_str(rec.state) + ")",
                0,
                0,
                {},
                {},
                {}};
    }
    if (!rec.manifest_sealed) {
        return {false,
                false,
                ErrorCode::ManifestIncomplete,
                "manifest must be finalized before uploading chunks",
                0,
                0,
                {},
                {},
                {}};
    }
    if (chunk_index >= rec.chunk_count) {
        return {false,
                false,
                ErrorCode::InvalidMetadata,
                "chunk_index out of range",
                0,
                0,
                {},
                {},
                {}};
    }

    const auto now = std::chrono::steady_clock::now();
    const ChunkRecord& chunk =
        rec.chunks[static_cast<std::size_t>(chunk_index)];
    ChunkTransferPlan plan;
    plan.file_size_bytes = rec.file_size_bytes;
    plan.expected_size = chunk.expected_size;
    plan.expected_sha256 = chunk.expected_sha256;
    plan.already_accepted = chunk.accepted;
    for (const auto& node_id : chunk.accepted_replicas) {
        if (auto nit = nodes_.find(node_id); nit != nodes_.end())
            plan.accepted_replicas.push_back(nit->second.endpoint);
    }
    if (plan.already_accepted) {
        plan.ok = true;
        return plan;
    }
    const auto candidates =
        select_replica_nodes_locked(rec, chunk_index, nodes_.size(), now);
    if (candidates.size() < required_replicas) {
        plan.error_code = ErrorCode::MetadataUnavailable;
        plan.error_message =
            "insufficient healthy chunk servers for replication factor " +
            std::to_string(required_replicas) +
            " (available=" + std::to_string(candidates.size()) + ")";
        return plan;
    }
    for (const auto& node : candidates) {
        if (chunk.accepted_replicas.size() + plan.target_replicas.size() >=
            required_replicas)
            break;
        if (chunk.accepted_replicas.count(node.node_id) == 0)
            plan.target_replicas.push_back(node);
    }
    plan.ok = true;
    return plan;
}

std::optional<UploadStatusResponse>
InMemoryMetadataStore::get_upload_status(const Sha512Digest& file_hash) const {
    const std::string key = hash_key(file_hash);
    std::lock_guard<std::mutex> lock(mutex_);
    auto it = contents_.find(key);
    if (it == contents_.end())
        return std::nullopt;
    const ContentRecord& rec = it->second;
    UploadStatusResponse resp;
    resp.file_hash = rec.file_hash;
    resp.state = rec.state;
    resp.chunk_count = rec.chunk_count;
    resp.accepted_count = rec.accepted_chunk_count;
    if (!rec.manifest_sealed)
        resp.missing_manifest_ranges = build_missing_manifest_ranges(rec);
    resp.missing_chunks = build_missing_chunk_ranges(rec);
    resp.message = rec.failure_reason;
    return resp;
}

std::optional<VerificationPlan> InMemoryMetadataStore::get_verification_plan(
    const Sha512Digest& file_hash) const {
    const std::string key = hash_key(file_hash);
    std::lock_guard<std::mutex> lock(mutex_);
    auto it = contents_.find(key);
    if (it == contents_.end())
        return std::nullopt;
    const ContentRecord& rec = it->second;
    const auto now = std::chrono::steady_clock::now();
    VerificationPlan plan{
        rec.file_hash, rec.file_size_bytes, rec.chunk_size_bytes, {}};
    plan.chunks.reserve(rec.chunks.size());
    for (uint64_t i = 0; i < rec.chunk_count; ++i) {
        const ChunkRecord& c = rec.chunks[static_cast<std::size_t>(i)];
        VerificationChunkPlan cp{i, c.expected_size, c.expected_sha256, {}};
        std::vector<NodeEndpoint> stale;
        for (const auto& node_id : c.accepted_replicas) {
            if (auto nit = nodes_.find(node_id); nit != nodes_.end()) {
                if (is_node_healthy_locked(nit->second, now))
                    cp.replicas.push_back(nit->second.endpoint);
                else
                    stale.push_back(nit->second.endpoint);
            }
        }
        cp.replicas.insert(cp.replicas.end(), stale.begin(), stale.end());
        plan.chunks.push_back(std::move(cp));
    }
    return plan;
}

std::optional<MetadataResponse>
InMemoryMetadataStore::get_file_metadata(const std::string& file_name) const {
    const auto norm_opt = normalize_filename(file_name);
    if (!norm_opt.has_value())
        return std::nullopt;
    std::lock_guard<std::mutex> lock(mutex_);
    auto fn_it = filenames_.find(*norm_opt);
    if (fn_it == filenames_.end())
        return std::nullopt;
    auto content_it = contents_.find(fn_it->second);
    if (content_it == contents_.end() ||
        content_it->second.state != ContentState::Committed)
        return std::nullopt;

    const auto now = std::chrono::steady_clock::now();
    const ContentRecord& rec = content_it->second;
    MetadataResponse resp{*norm_opt,
                          rec.file_hash,
                          rec.file_size_bytes,
                          rec.chunk_size_bytes,
                          {}};
    resp.chunks.reserve(rec.chunks.size());
    for (uint64_t i = 0; i < rec.chunk_count; ++i) {
        const ChunkRecord& c = rec.chunks[static_cast<std::size_t>(i)];
        dfg::protocol::ChunkLocationInfo loc{
            i, c.expected_size, c.expected_sha256, {}};
        std::vector<NodeEndpoint> stale;
        for (const auto& node_id : c.accepted_replicas) {
            if (auto nit = nodes_.find(node_id); nit != nodes_.end()) {
                if (is_node_healthy_locked(nit->second, now))
                    loc.replicas.push_back(nit->second.endpoint);
                else
                    stale.push_back(nit->second.endpoint);
            }
        }
        loc.replicas.insert(loc.replicas.end(), stale.begin(), stale.end());
        resp.chunks.push_back(std::move(loc));
    }
    return resp;
}

ListFilesResponse
InMemoryMetadataStore::list_committed_files(uint32_t limit,
                                            const std::string& cursor) const {
    const uint32_t bounded_limit =
        (limit == 0) ? 40U : std::min<uint32_t>(limit, 1000U);
    std::lock_guard<std::mutex> lock(mutex_);
    std::map<std::string, const ContentRecord*> committed;
    for (const auto& [name, key] : filenames_) {
        if (!cursor.empty() && name <= cursor)
            continue;
        auto it = contents_.find(key);
        if (it != contents_.end() &&
            it->second.state == ContentState::Committed) {
            committed.emplace(name, &it->second);
        }
    }
    ListFilesResponse resp;
    std::size_t count = 0;
    for (const auto& [name, rec] : committed) {
        if (count >= bounded_limit) {
            resp.next_cursor = resp.files.back().file_name;
            break;
        }
        resp.files.push_back({name, rec->file_hash, rec->file_size_bytes});
        ++count;
    }
    return resp;
}

} // namespace dfg::metadata
