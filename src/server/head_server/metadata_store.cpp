#include "metadata_store.hpp"

#include <algorithm>
#include <cctype>
#include <map>

namespace dfg::metadata {
namespace {

constexpr std::size_t MAX_FILENAME_LEN = 512;
constexpr uint64_t MAX_CHUNKS_PER_FILE = 1ULL << 20; // 1M chunks sanity cap

std::string hash_key(const Sha512Digest& h) {
    return dfg::crypto::digest_to_hex(h);
}

template <typename Predicate>
std::vector<ChunkRange> collect_ranges(std::size_t total, Predicate is_missing) {
    std::vector<ChunkRange> ranges;
    std::size_t i = 0;
    while (i < total) {
        if (!is_missing(i)) {
            ++i;
            continue;
        }
        const std::size_t start = i;
        while (i < total && is_missing(i)) {
            ++i;
        }
        ranges.push_back(ChunkRange{static_cast<uint64_t>(start),
                                    static_cast<uint64_t>(i - start)});
    }
    return ranges;
}

uint64_t compute_expected_chunk_count(uint64_t file_size, uint64_t chunk_size) noexcept {
    if (file_size == 0) {
        return 0;
    }
    return (file_size - 1) / chunk_size + 1;
}

} // namespace

std::optional<std::string> normalize_filename(std::string_view raw_name) {
    if (raw_name.empty() || raw_name.size() > MAX_FILENAME_LEN) {
        return std::nullopt;
    }
    if (raw_name.front() == '/' || raw_name.back() == '/') {
        return std::nullopt;
    }

    for (unsigned char c : raw_name) {
        if (c == '\0' || c == '\\' || std::iscntrl(c)) {
            return std::nullopt;
        }
    }

    std::size_t start = 0;
    while (start < raw_name.size()) {
        const std::size_t slash = raw_name.find('/', start);
        const std::size_t end = (slash == std::string_view::npos) ? raw_name.size() : slash;
        const std::string_view segment = raw_name.substr(start, end - start);
        if (segment.empty() || segment == "." || segment == "..") {
            return std::nullopt;
        }
        if (slash == std::string_view::npos) {
            break;
        }
        start = slash + 1;
    }

    return std::string(raw_name);
}

InMemoryMetadataStore::InMemoryMetadataStore(std::shared_ptr<IMetadataSync> sync)
    : sync_(sync ? std::move(sync) : std::make_shared<NoopMetadataSync>()) {}

uint64_t InMemoryMetadataStore::expected_chunk_size(const ContentRecord& rec,
                                                    uint64_t chunk_index) noexcept {
    if (chunk_index + 1 < rec.chunk_count) {
        return rec.chunk_size_bytes;
    }
    const uint64_t prev_bytes = chunk_index * rec.chunk_size_bytes;
    return rec.file_size_bytes - prev_bytes;
}

std::vector<ChunkRange> InMemoryMetadataStore::build_missing_manifest_ranges(const ContentRecord& rec) {
    return collect_ranges(rec.chunks.size(), [&](std::size_t i) {
        return !rec.chunks[i].manifest_present;
    });
}

std::vector<ChunkRange> InMemoryMetadataStore::build_missing_chunk_ranges(const ContentRecord& rec) {
    return collect_ranges(rec.chunks.size(), [&](std::size_t i) {
        return !rec.chunks[i].accepted;
    });
}

std::vector<NodeEndpoint> InMemoryMetadataStore::select_replica_nodes_locked(
    const ContentRecord& rec,
    uint64_t chunk_index,
    std::size_t count) const {
    if (nodes_.empty() || count == 0) {
        return {};
    }

    std::vector<NodeEndpoint> sorted;
    sorted.reserve(nodes_.size());
    for (const auto& [_, endpoint] : nodes_) {
        sorted.push_back(endpoint);
    }
    std::sort(sorted.begin(), sorted.end(), [](const NodeEndpoint& a, const NodeEndpoint& b) {
        return a.node_id < b.node_id;
    });

    const std::size_t n = sorted.size();
    const std::size_t take = std::min(count, n);
    const std::size_t offset = (static_cast<std::size_t>(rec.file_hash[0]) +
                                static_cast<std::size_t>(chunk_index)) % n;

    std::vector<NodeEndpoint> picked;
    picked.reserve(take);
    for (std::size_t i = 0; i < take; ++i) {
        picked.push_back(sorted[(offset + i) % n]);
    }
    return picked;
}

void InMemoryMetadataStore::register_chunk_server(const NodeEndpoint& node) {
    if (node.node_id.empty() || node.host.empty() || node.port == 0) {
        return;
    }
    {
        std::lock_guard<std::mutex> lock(mutex_);
        nodes_[node.node_id] = node;
    }
    // TODO(redis): Broadcast node membership update via Redis registry/heartbeat keys.
    sync_->on_node_registered(node);
}

std::vector<NodeEndpoint> InMemoryMetadataStore::list_chunk_servers() const {
    std::lock_guard<std::mutex> lock(mutex_);
    std::vector<NodeEndpoint> out;
    out.reserve(nodes_.size());
    for (const auto& [_, endpoint] : nodes_) {
        out.push_back(endpoint);
    }
    return out;
}

RegisterUploadResult InMemoryMetadataStore::register_upload(
    const RegisterUploadRequest& req,
    const std::string& head_server_id) {
    RegisterUploadResult result;

    const auto norm_opt = normalize_filename(req.file_name);
    if (!norm_opt.has_value()) {
        result.error_code = ErrorCode::InvalidMetadata;
        result.error_message = "invalid filename";
        return result;
    }
    if (req.chunk_size_bytes == 0) {
        result.error_code = ErrorCode::InvalidMetadata;
        result.error_message = "chunk_size_bytes must be positive";
        return result;
    }
    if (req.file_hash_algo != dfg::crypto::HashAlgorithm::Sha512 ||
        req.chunk_hash_algo != dfg::crypto::HashAlgorithm::Sha256) {
        result.error_code = ErrorCode::InvalidMetadata;
        result.error_message = "unsupported hash algorithm (expected SHA-512 / SHA-256)";
        return result;
    }

    const uint64_t expected_count = compute_expected_chunk_count(req.file_size_bytes, req.chunk_size_bytes);
    if (req.chunk_count != expected_count || req.chunk_count > MAX_CHUNKS_PER_FILE) {
        result.error_code = ErrorCode::InvalidMetadata;
        result.error_message = "chunk_count inconsistent with file_size_bytes and chunk_size_bytes";
        return result;
    }

    const std::string& norm_name = *norm_opt;
    const std::string key = hash_key(req.file_hash);
    bool notify_created = false;

    {
        std::lock_guard<std::mutex> lock(mutex_);

        // 1. Filename already registered?
        if (auto fn_it = filenames_.find(norm_name); fn_it != filenames_.end()) {
            const std::string& existing_key = fn_it->second;
            auto content_it = contents_.find(existing_key);
            if (content_it == contents_.end()) {
                result.error_code = ErrorCode::InternalError;
                result.error_message = "dangling filename record";
                return result;
            }
            const ContentRecord& rec = content_it->second;

            // Committed filename always returns FILE_ALREADY_EXISTS even if hash matches.
            if (rec.state == ContentState::Committed) {
                result.is_filename_conflict = true;
                result.error_code = ErrorCode::Conflict;
                result.error_message = "FILE_ALREADY_EXISTS: committed filename already exists";
                return result;
            }

            // Same filename with different SHA-512 is a conflict.
            if (existing_key != key) {
                result.is_filename_conflict = true;
                result.error_code = ErrorCode::Conflict;
                result.error_message = "FILE_ALREADY_EXISTS: filename bound to a different SHA-512";
                return result;
            }

            // Idempotent retry of same incomplete registration.
            result.ok = true;
            result.response = RegisterUploadResponse{
                RegisterOutcome::Resumed,
                rec.state,
                rec.file_hash,
                rec.assigned_head_id,
                rec.chunk_size_bytes,
                rec.chunk_count
            };
            return result;
        }

        // 2. Content with same SHA-512 already exists? (Whole-file deduplication)
        if (auto content_it = contents_.find(key); content_it != contents_.end()) {
            ContentRecord& rec = content_it->second;

            if (rec.state == ContentState::Deleting || rec.state == ContentState::Deleted) {
                result.is_filename_conflict = true;
                result.error_code = ErrorCode::Conflict;
                result.error_message = "content is currently being deleted; retry later";
                return result;
            }

            if (rec.file_size_bytes != req.file_size_bytes) {
                result.error_code = ErrorCode::InvalidMetadata;
                result.error_message = "file size conflicts with existing content record for SHA-512";
                return result;
            }

            filenames_[norm_name] = key;
            rec.aliases.insert(norm_name);

            const RegisterOutcome outcome = (rec.state == ContentState::Committed)
                ? RegisterOutcome::DedupCommitted
                : RegisterOutcome::WaitingForContent;

            result.ok = true;
            result.response = RegisterUploadResponse{
                outcome,
                rec.state,
                rec.file_hash,
                rec.assigned_head_id,
                rec.chunk_size_bytes,
                rec.chunk_count
            };
            return result;
        }

        // 3. New content record + active uploader election.
        ContentRecord rec;
        rec.file_hash = req.file_hash;
        rec.file_size_bytes = req.file_size_bytes;
        rec.chunk_size_bytes = req.chunk_size_bytes;
        rec.chunk_count = req.chunk_count;
        rec.state = ContentState::RegisteringManifest;
        rec.assigned_head_id = head_server_id;
        rec.aliases.insert(norm_name);
        rec.chunks.resize(static_cast<std::size_t>(req.chunk_count));
        for (uint64_t i = 0; i < req.chunk_count; ++i) {
            rec.chunks[static_cast<std::size_t>(i)].expected_size = expected_chunk_size(rec, i);
        }

        filenames_[norm_name] = key;
        contents_.emplace(key, std::move(rec));
        notify_created = true;

        result.ok = true;
        result.response = RegisterUploadResponse{
            RegisterOutcome::Created,
            ContentState::RegisteringManifest,
            req.file_hash,
            head_server_id,
            req.chunk_size_bytes,
            req.chunk_count
        };
    }

    if (notify_created) {
        // TODO(redis): Persist reservation atomically in Redis and publish cross-head event.
        sync_->on_content_state_changed(req.file_hash, ContentState::RegisteringManifest);
    }
    return result;
}

ManifestPartResult InMemoryMetadataStore::register_manifest_part(
    const RegisterManifestPartRequest& req) {
    ManifestPartResult result;
    const std::string key = hash_key(req.file_hash);

    std::lock_guard<std::mutex> lock(mutex_);
    auto it = contents_.find(key);
    if (it == contents_.end()) {
        result.error_code = ErrorCode::NotFound;
        result.error_message = "content record not registered";
        return result;
    }

    ContentRecord& rec = it->second;
    if (rec.manifest_sealed) {
        // Allow idempotent replay of already-sealed identical entries; reject conflicts.
        if (req.start_chunk_index > rec.chunk_count ||
            req.chunk_hashes.size() > rec.chunk_count - req.start_chunk_index) {
            result.error_code = ErrorCode::InvalidMetadata;
            result.error_message = "manifest batch out of bounds";
            return result;
        }
        for (std::size_t i = 0; i < req.chunk_hashes.size(); ++i) {
            const auto idx = static_cast<std::size_t>(req.start_chunk_index) + i;
            if (rec.chunks[idx].expected_sha256 != req.chunk_hashes[i]) {
                result.error_code = ErrorCode::Conflict;
                result.error_message = "manifest is immutable and hash conflicts";
                return result;
            }
        }
        result.ok = true;
        result.response = {rec.file_hash, rec.manifest_present_count, rec.chunk_count};
        return result;
    }

    if (req.start_chunk_index > rec.chunk_count ||
        req.chunk_hashes.size() > rec.chunk_count - req.start_chunk_index) {
        result.error_code = ErrorCode::InvalidMetadata;
        result.error_message = "manifest batch out of bounds";
        return result;
    }

    // Validate entire batch atomically before mutating state.
    for (std::size_t i = 0; i < req.chunk_hashes.size(); ++i) {
        const auto idx = static_cast<std::size_t>(req.start_chunk_index) + i;
        if (rec.chunks[idx].manifest_present &&
            rec.chunks[idx].expected_sha256 != req.chunk_hashes[i]) {
            result.error_code = ErrorCode::Conflict;
            result.error_message = "conflicting SHA-256 for chunk index " + std::to_string(idx);
            return result;
        }
    }

    for (std::size_t i = 0; i < req.chunk_hashes.size(); ++i) {
        const auto idx = static_cast<std::size_t>(req.start_chunk_index) + i;
        auto& chunk = rec.chunks[idx];
        if (!chunk.manifest_present) {
            chunk.manifest_present = true;
            chunk.expected_sha256 = req.chunk_hashes[i];
            ++rec.manifest_present_count;
        }
    }

    result.ok = true;
    result.response = {rec.file_hash, rec.manifest_present_count, rec.chunk_count};
    return result;
}

FinalizeManifestResult InMemoryMetadataStore::finalize_manifest(const Sha512Digest& file_hash) {
    FinalizeManifestResult result;
    const std::string key = hash_key(file_hash);
    bool transitioned = false;
    ContentState new_state = ContentState::ReadyForUpload;

    {
        std::lock_guard<std::mutex> lock(mutex_);
        auto it = contents_.find(key);
        if (it == contents_.end()) {
            result.error_code = ErrorCode::NotFound;
            result.error_message = "content record not registered";
            return result;
        }

        ContentRecord& rec = it->second;
        if (rec.manifest_sealed) {
            result.ok = true;
            result.response = {rec.file_hash, rec.state, rec.chunk_count};
            return result;
        }

        if (rec.manifest_present_count != rec.chunk_count) {
            result.error_code = ErrorCode::ManifestIncomplete;
            result.error_message = "manifest incomplete: " +
                std::to_string(rec.manifest_present_count) + "/" + std::to_string(rec.chunk_count);
            return result;
        }

        rec.manifest_sealed = true;
        rec.state = ContentState::ReadyForUpload;
        new_state = rec.state;
        transitioned = true;

        result.ok = true;
        result.response = {rec.file_hash, rec.state, rec.chunk_count};
    }

    if (transitioned) {
        sync_->on_content_state_changed(file_hash, new_state);
    }
    return result;
}

ChunkTransferPlan InMemoryMetadataStore::get_chunk_transfer_plan(
    const Sha512Digest& file_hash,
    uint64_t chunk_index,
    std::size_t required_replicas) {
    ChunkTransferPlan plan;
    const std::string key = hash_key(file_hash);

    std::lock_guard<std::mutex> lock(mutex_);
    auto it = contents_.find(key);
    if (it == contents_.end()) {
        plan.error_code = ErrorCode::NotFound;
        plan.error_message = "content record not found";
        return plan;
    }

    const ContentRecord& rec = it->second;
    if (!rec.manifest_sealed) {
        plan.error_code = ErrorCode::ManifestIncomplete;
        plan.error_message = "manifest must be finalized before uploading chunks";
        return plan;
    }
    if (chunk_index >= rec.chunk_count) {
        plan.error_code = ErrorCode::InvalidMetadata;
        plan.error_message = "chunk_index out of range";
        return plan;
    }

    const ChunkRecord& chunk = rec.chunks[static_cast<std::size_t>(chunk_index)];
    plan.file_size_bytes = rec.file_size_bytes;
    plan.expected_size = chunk.expected_size;
    plan.expected_sha256 = chunk.expected_sha256;
    plan.already_accepted = chunk.accepted;

    for (const auto& node_id : chunk.accepted_replicas) {
        if (auto nit = nodes_.find(node_id); nit != nodes_.end()) {
            plan.accepted_replicas.push_back(nit->second);
        }
    }

    if (plan.already_accepted) {
        plan.ok = true;
        return plan;
    }

    if (nodes_.size() < required_replicas) {
        plan.error_code = ErrorCode::MetadataUnavailable;
        plan.error_message = "insufficient healthy chunk servers for replication factor " +
            std::to_string(required_replicas) + " (available=" + std::to_string(nodes_.size()) + ")";
        return plan;
    }

    // Reuse already-accepted replicas first, then select remaining targets deterministically.
    plan.target_replicas = select_replica_nodes_locked(rec, chunk_index, nodes_.size());
    std::vector<NodeEndpoint> needed;
    std::set<std::string> already_ids = chunk.accepted_replicas;
    for (const auto& node : plan.target_replicas) {
        if (already_ids.size() + needed.size() >= required_replicas) {
            break;
        }
        if (already_ids.count(node.node_id) == 0) {
            needed.push_back(node);
        }
    }
    plan.target_replicas = std::move(needed);
    plan.ok = true;
    return plan;
}

RecordReplicaResult InMemoryMetadataStore::record_replica_accepted(
    const Sha512Digest& file_hash,
    uint64_t chunk_index,
    const std::string& node_id,
    std::size_t required_replicas) {
    RecordReplicaResult result;
    const std::string key = hash_key(file_hash);
    bool newly_accepted = false;

    {
        std::lock_guard<std::mutex> lock(mutex_);
        auto it = contents_.find(key);
        if (it == contents_.end()) {
            result.error_code = ErrorCode::NotFound;
            result.error_message = "content record not found";
            return result;
        }
        ContentRecord& rec = it->second;
        if (!rec.manifest_sealed || chunk_index >= rec.chunk_count) {
            result.error_code = ErrorCode::InvalidMetadata;
            result.error_message = "invalid chunk acceptance target";
            return result;
        }

        ChunkRecord& chunk = rec.chunks[static_cast<std::size_t>(chunk_index)];
        chunk.accepted_replicas.insert(node_id);

        if (rec.state == ContentState::ReadyForUpload) {
            rec.state = ContentState::Uploading;
        }

        if (!chunk.accepted && chunk.accepted_replicas.size() >= required_replicas) {
            chunk.accepted = true;
            ++rec.accepted_chunk_count;
            newly_accepted = true;
        }

        result.ok = true;
        result.chunk_accepted = chunk.accepted;
        result.accepted_replica_count = static_cast<uint32_t>(chunk.accepted_replicas.size());
    }

    if (newly_accepted) {
        // TODO(redis): Commit replica/chunk acceptance atomically in Redis before client UPLOAD_ACK.
        sync_->on_chunk_accepted(file_hash, chunk_index);
    }
    return result;
}

std::optional<UploadStatusResponse> InMemoryMetadataStore::get_upload_status(
    const Sha512Digest& file_hash) const {
    const std::string key = hash_key(file_hash);
    std::lock_guard<std::mutex> lock(mutex_);
    auto it = contents_.find(key);
    if (it == contents_.end()) {
        return std::nullopt;
    }

    const ContentRecord& rec = it->second;
    UploadStatusResponse resp;
    resp.file_hash = rec.file_hash;
    resp.state = rec.state;
    resp.chunk_count = rec.chunk_count;
    resp.accepted_count = rec.accepted_chunk_count;
    if (!rec.manifest_sealed) {
        resp.missing_manifest_ranges = build_missing_manifest_ranges(rec);
    }
    resp.missing_chunks = build_missing_chunk_ranges(rec);
    resp.message = rec.failure_reason;
    return resp;
}

BeginVerificationResult InMemoryMetadataStore::begin_verification(
    const Sha512Digest& file_hash,
    const std::string& owner_head_id,
    std::chrono::seconds lease_duration) {
    BeginVerificationResult result;
    const std::string key = hash_key(file_hash);
    bool transitioned = false;

    {
        std::lock_guard<std::mutex> lock(mutex_);
        auto it = contents_.find(key);
        if (it == contents_.end()) {
            result.status = BeginVerificationStatus::NotFound;
            result.message = "content record not found";
            return result;
        }

        ContentRecord& rec = it->second;
        result.state = rec.state;

        if (rec.state == ContentState::Committed) {
            result.status = BeginVerificationStatus::AlreadyCommitted;
            return result;
        }
        if (rec.state == ContentState::VerificationFailed) {
            result.status = BeginVerificationStatus::VerificationFailed;
            result.message = rec.failure_reason;
            return result;
        }
        const auto now = std::chrono::steady_clock::now();
        if (rec.state == ContentState::Verifying && now < rec.verification_lease_until) {
            result.status = BeginVerificationStatus::AlreadyVerifying;
            return result;
        }
        if (!rec.manifest_sealed || rec.accepted_chunk_count != rec.chunk_count) {
            result.status = BeginVerificationStatus::NotReady;
            result.message = "not all chunks accepted (" +
                std::to_string(rec.accepted_chunk_count) + "/" +
                std::to_string(rec.chunk_count) + ")";
            return result;
        }

        rec.state = ContentState::Verifying;
        rec.verification_owner = owner_head_id;
        rec.verification_lease_until = now + lease_duration;
        result.status = BeginVerificationStatus::Started;
        result.state = ContentState::Verifying;
        transitioned = true;
    }

    if (transitioned) {
        sync_->on_content_state_changed(file_hash, ContentState::Verifying);
    }
    return result;
}

std::optional<VerificationPlan> InMemoryMetadataStore::get_verification_plan(
    const Sha512Digest& file_hash) const {
    const std::string key = hash_key(file_hash);
    std::lock_guard<std::mutex> lock(mutex_);
    auto it = contents_.find(key);
    if (it == contents_.end()) {
        return std::nullopt;
    }

    const ContentRecord& rec = it->second;
    VerificationPlan plan;
    plan.file_hash = rec.file_hash;
    plan.file_size_bytes = rec.file_size_bytes;
    plan.chunk_size_bytes = rec.chunk_size_bytes;
    plan.chunks.reserve(rec.chunks.size());

    for (uint64_t i = 0; i < rec.chunk_count; ++i) {
        const ChunkRecord& c = rec.chunks[static_cast<std::size_t>(i)];
        VerificationChunkPlan cp;
        cp.chunk_index = i;
        cp.expected_size = c.expected_size;
        cp.expected_sha256 = c.expected_sha256;
        for (const auto& node_id : c.accepted_replicas) {
            if (auto nit = nodes_.find(node_id); nit != nodes_.end()) {
                cp.replicas.push_back(nit->second);
            }
        }
        plan.chunks.push_back(std::move(cp));
    }

    return plan;
}

bool InMemoryMetadataStore::commit_verified_content(
    const Sha512Digest& file_hash,
    const std::string& owner_head_id) {
    const std::string key = hash_key(file_hash);
    bool committed = false;

    {
        std::lock_guard<std::mutex> lock(mutex_);
        auto it = contents_.find(key);
        if (it == contents_.end()) {
            return false;
        }
        ContentRecord& rec = it->second;
        if (rec.state != ContentState::Verifying || rec.verification_owner != owner_head_id) {
            return false;
        }
        rec.state = ContentState::Committed;
        rec.verification_owner.clear();
        rec.verification_lease_until = {};
        rec.failure_reason.clear();
        committed = true;
    }

    if (committed) {
        // TODO(redis): Atomically flip content state to COMMITTED in Redis so all waiting
        // filename aliases across all head servers become visible immediately.
        sync_->on_content_state_changed(file_hash, ContentState::Committed);
    }
    return committed;
}

bool InMemoryMetadataStore::mark_verification_failed(
    const Sha512Digest& file_hash,
    const std::string& owner_head_id,
    const std::string& reason) {
    const std::string key = hash_key(file_hash);
    bool failed = false;

    {
        std::lock_guard<std::mutex> lock(mutex_);
        auto it = contents_.find(key);
        if (it == contents_.end()) {
            return false;
        }
        ContentRecord& rec = it->second;
        if (rec.state != ContentState::Verifying || rec.verification_owner != owner_head_id) {
            return false;
        }
        rec.state = ContentState::VerificationFailed;
        rec.verification_owner.clear();
        rec.verification_lease_until = {};
        rec.failure_reason = reason;
        failed = true;
    }

    if (failed) {
        sync_->on_content_state_changed(file_hash, ContentState::VerificationFailed);
    }
    return failed;
}

std::optional<MetadataResponse> InMemoryMetadataStore::get_file_metadata(
    const std::string& file_name) const {
    const auto norm_opt = normalize_filename(file_name);
    if (!norm_opt.has_value()) {
        return std::nullopt;
    }

    std::lock_guard<std::mutex> lock(mutex_);
    auto fn_it = filenames_.find(*norm_opt);
    if (fn_it == filenames_.end()) {
        return std::nullopt;
    }

    auto content_it = contents_.find(fn_it->second);
    if (content_it == contents_.end()) {
        return std::nullopt;
    }

    const ContentRecord& rec = content_it->second;
    // Visibility invariant: uncommitted content is never exposed via metadata lookup.
    if (rec.state != ContentState::Committed) {
        return std::nullopt;
    }

    MetadataResponse resp;
    resp.file_name = *norm_opt;
    resp.file_hash = rec.file_hash;
    resp.file_size_bytes = rec.file_size_bytes;
    resp.chunk_size_bytes = rec.chunk_size_bytes;
    resp.chunks.reserve(rec.chunks.size());

    for (uint64_t i = 0; i < rec.chunk_count; ++i) {
        const ChunkRecord& c = rec.chunks[static_cast<std::size_t>(i)];
        dfg::protocol::ChunkLocationInfo loc;
        loc.chunk_index = i;
        loc.expected_size = c.expected_size;
        loc.expected_sha256 = c.expected_sha256;
        for (const auto& node_id : c.accepted_replicas) {
            if (auto nit = nodes_.find(node_id); nit != nodes_.end()) {
                loc.replicas.push_back(nit->second);
            }
        }
        resp.chunks.push_back(std::move(loc));
    }

    return resp;
}

ListFilesResponse InMemoryMetadataStore::list_committed_files(
    uint32_t limit,
    const std::string& cursor) const {
    const uint32_t bounded_limit = (limit == 0) ? 40U : std::min<uint32_t>(limit, 1000U);

    std::lock_guard<std::mutex> lock(mutex_);
    std::map<std::string, const ContentRecord*> committed;
    for (const auto& [name, key] : filenames_) {
        if (!cursor.empty() && name <= cursor) {
            continue;
        }
        auto it = contents_.find(key);
        if (it != contents_.end() && it->second.state == ContentState::Committed) {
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
        resp.files.push_back(dfg::protocol::FileSummary{name, rec->file_hash, rec->file_size_bytes});
        ++count;
    }

    return resp;
}

DeleteFileResult InMemoryMetadataStore::delete_filename(const std::string& file_name) {
    DeleteFileResult result;
    const auto norm_opt = normalize_filename(file_name);
    if (!norm_opt.has_value()) {
        return result;
    }
    result.normalized_name = *norm_opt;

    Sha512Digest notify_hash{};
    bool marked_gc = false;

    {
        std::lock_guard<std::mutex> lock(mutex_);
        auto fn_it = filenames_.find(*norm_opt);
        if (fn_it == filenames_.end()) {
            return result;
        }
        result.found = true;

        const std::string key = fn_it->second;
        filenames_.erase(fn_it);

        auto content_it = contents_.find(key);
        if (content_it != contents_.end()) {
            ContentRecord& rec = content_it->second;
            rec.aliases.erase(*norm_opt);
            if (rec.aliases.empty() && rec.state != ContentState::Verifying) {
                rec.state = ContentState::GcEligible;
                result.gc_eligible = true;
                notify_hash = rec.file_hash;
                marked_gc = true;
            }
        }
    }

    if (marked_gc) {
        // TODO(redis): Schedule async GC sweep across chunk servers once grace period elapses.
        sync_->on_content_state_changed(notify_hash, ContentState::GcEligible);
    }
    return result;
}

} // namespace dfg::metadata
