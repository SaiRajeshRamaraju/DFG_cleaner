#include "server/head_server/metadata/in_memory_metadata_store.hpp"

#include "network/rpc/rpc_codec.hpp"

#include <algorithm>
#include <cctype>

namespace dfg::metadata {
namespace {

constexpr std::size_t MAX_FILENAME_LEN = 512;
// Kept aligned with MAX_METADATA_CHUNKS in rpc_codec_data.cpp so registered
// files remain representable in METADATA_RESP.
constexpr uint64_t MAX_CHUNKS_PER_FILE = 262144;

// True for terminal or GC states that reject manifest and upload updates.
bool is_inactive_or_gc_state(ContentState s) noexcept {
    return s == ContentState::VerificationFailed ||
           s == ContentState::Expired || s == ContentState::GcEligible ||
           s == ContentState::Deleting || s == ContentState::Deleted;
}

// Hex-encodes a SHA-512 digest for contents_ map lookup.
std::string hash_key(const Sha512Digest& h) {
    return dfg::crypto::digest_to_hex(h);
}

// Returns ceil(file_size / chunk_size), or 0 for empty files.
// Caller must ensure chunk_size > 0.
uint64_t compute_expected_chunk_count(uint64_t file_size,
                                      uint64_t chunk_size) noexcept {
    return (file_size == 0) ? 0 : ((file_size - 1) / chunk_size + 1);
}

} // namespace

std::optional<std::string> normalize_filename(std::string_view raw_name) {
    if (raw_name.empty() || raw_name.size() > MAX_FILENAME_LEN)
        return std::nullopt;
    if (raw_name.front() == '/' || raw_name.back() == '/')
        return std::nullopt;
    for (unsigned char c : raw_name) {
        if (c == '\0' || c == '\\' || std::iscntrl(c))
            return std::nullopt;
    }
    for (std::size_t start = 0; start < raw_name.size();) {
        const std::size_t slash = raw_name.find('/', start);
        const std::size_t end =
            (slash == std::string_view::npos) ? raw_name.size() : slash;
        const std::string_view seg = raw_name.substr(start, end - start);
        if (seg.empty() || seg == "." || seg == "..")
            return std::nullopt;
        if (slash == std::string_view::npos)
            break;
        start = slash + 1;
    }
    return std::string(raw_name);
}

InMemoryMetadataStore::InMemoryMetadataStore(
    std::shared_ptr<IMetadataSync> sync)
    : sync_(sync ? std::move(sync) : std::make_shared<NoopMetadataSync>()) {
}

uint64_t InMemoryMetadataStore::expected_chunk_size(const ContentRecord& rec,
                                                    uint64_t idx) noexcept {
    return (idx + 1 < rec.chunk_count)
               ? rec.chunk_size_bytes
               : (rec.file_size_bytes - idx * rec.chunk_size_bytes);
}

void InMemoryMetadataStore::register_chunk_server(const NodeEndpoint& node) {
    if (node.node_id.empty() || node.host.empty() || node.port == 0)
        return;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        nodes_[node.node_id] =
            NodeEntry{node, std::chrono::steady_clock::now()};
    }
    // TODO(redis): Broadcast node membership update via Redis
    // registry/heartbeat keys.
    sync_->on_node_registered(node);
}

bool InMemoryMetadataStore::record_node_heartbeat(
    const std::string& node_id, std::chrono::steady_clock::time_point now) {
    if (node_id.empty())
        return false;
    std::lock_guard<std::mutex> lock(mutex_);
    auto it = nodes_.find(node_id);
    if (it == nodes_.end())
        return false;
    it->second.last_seen = now;
    return true;
}

void InMemoryMetadataStore::set_node_heartbeat_timeout(
    std::chrono::milliseconds timeout) {
    std::lock_guard<std::mutex> lock(mutex_);
    node_heartbeat_timeout_ =
        (timeout.count() > 0) ? timeout : std::chrono::milliseconds{0};
}

RegisterUploadResult
InMemoryMetadataStore::register_upload(const RegisterUploadRequest& req,
                                       const std::string& head_server_id) {
    RegisterUploadResult result;
    const auto norm_opt = normalize_filename(req.file_name);
    if (!norm_opt.has_value()) {
        return {
            false, false, ErrorCode::InvalidMetadata, "invalid filename", {}};
    }
    if (req.chunk_size_bytes == 0) {
        return {false,
                false,
                ErrorCode::InvalidMetadata,
                "chunk_size_bytes must be positive",
                {}};
    }
    if (req.file_hash_algo != dfg::crypto::HashAlgorithm::Sha512 ||
        req.chunk_hash_algo != dfg::crypto::HashAlgorithm::Sha256) {
        return {false,
                false,
                ErrorCode::InvalidMetadata,
                "unsupported hash algorithm (expected SHA-512 / SHA-256)",
                {}};
    }
    const uint64_t expected_count =
        compute_expected_chunk_count(req.file_size_bytes, req.chunk_size_bytes);
    if (req.chunk_count != expected_count ||
        req.chunk_count > MAX_CHUNKS_PER_FILE) {
        return {false,
                false,
                ErrorCode::InvalidMetadata,
                "chunk_count inconsistent with file_size_bytes and "
                "chunk_size_bytes",
                {}};
    }

    const std::string& norm_name = *norm_opt;
    const std::string key = hash_key(req.file_hash);
    bool notify_created = false;

    {
        std::lock_guard<std::mutex> lock(mutex_);
        if (auto fn_it = filenames_.find(norm_name);
            fn_it != filenames_.end()) {
            const std::string& existing_key = fn_it->second;
            auto content_it = contents_.find(existing_key);
            if (content_it == contents_.end()) {
                return {false,
                        false,
                        ErrorCode::InternalError,
                        "dangling filename record",
                        {}};
            }
            const ContentRecord& rec = content_it->second;
            if (rec.state == ContentState::Committed) {
                return {
                    false,
                    true,
                    ErrorCode::Conflict,
                    "FILE_ALREADY_EXISTS: committed filename already exists",
                    {}};
            }
            if (existing_key != key) {
                return {false,
                        true,
                        ErrorCode::Conflict,
                        "FILE_ALREADY_EXISTS: filename bound to a different "
                        "SHA-512",
                        {}};
            }
            if (rec.file_size_bytes != req.file_size_bytes) {
                return {false,
                        false,
                        ErrorCode::InvalidMetadata,
                        "file size conflicts with existing registration",
                        {}};
            }
            result.ok = true;
            result.response = {RegisterOutcome::Resumed,
                               rec.state,
                               rec.file_hash,
                               rec.assigned_head_id,
                               rec.chunk_size_bytes,
                               rec.chunk_count};
            return result;
        }

        if (auto content_it = contents_.find(key);
            content_it != contents_.end()) {
            ContentRecord& rec = content_it->second;
            if (is_inactive_or_gc_state(rec.state)) {
                return {false,
                        true,
                        ErrorCode::Conflict,
                        "content is unavailable (state=" +
                            dfg::protocol::content_state_str(rec.state) +
                            "); retry later",
                        {}};
            }
            if (rec.file_size_bytes != req.file_size_bytes) {
                return {false,
                        false,
                        ErrorCode::InvalidMetadata,
                        "file size conflicts with existing content record for "
                        "SHA-512",
                        {}};
            }
            filenames_[norm_name] = key;
            rec.aliases.insert(norm_name);
            const auto outcome = (rec.state == ContentState::Committed)
                                     ? RegisterOutcome::DedupCommitted
                                     : RegisterOutcome::WaitingForContent;
            result.ok = true;
            result.response = {outcome,
                               rec.state,
                               rec.file_hash,
                               rec.assigned_head_id,
                               rec.chunk_size_bytes,
                               rec.chunk_count};
            return result;
        }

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
            rec.chunks[static_cast<std::size_t>(i)].expected_size =
                expected_chunk_size(rec, i);
        }
        filenames_[norm_name] = key;
        contents_.emplace(key, std::move(rec));
        notify_created = true;
        result.ok = true;
        result.response = {RegisterOutcome::Created,
                           ContentState::RegisteringManifest,
                           req.file_hash,
                           head_server_id,
                           req.chunk_size_bytes,
                           req.chunk_count};
    }

    if (notify_created) {
        // TODO(redis): Persist reservation atomically in Redis and publish
        // cross-head event.
        sync_->on_content_state_changed(req.file_hash,
                                        ContentState::RegisteringManifest);
    }
    return result;
}

ManifestPartResult InMemoryMetadataStore::register_manifest_part(
    const RegisterManifestPartRequest& req) {
    const std::string key = hash_key(req.file_hash);
    std::lock_guard<std::mutex> lock(mutex_);
    auto it = contents_.find(key);
    if (it == contents_.end())
        return {
            false, ErrorCode::NotFound, "content record not registered", {}};

    ContentRecord& rec = it->second;
    if (is_inactive_or_gc_state(rec.state)) {
        return {false,
                ErrorCode::Conflict,
                "content is not accepting manifest updates (state=" +
                    dfg::protocol::content_state_str(rec.state) + ")",
                {}};
    }
    if (req.start_chunk_index > rec.chunk_count ||
        req.chunk_hashes.size() > rec.chunk_count - req.start_chunk_index) {
        return {false,
                ErrorCode::InvalidMetadata,
                "manifest batch out of bounds",
                {}};
    }
    if (rec.manifest_sealed) {
        for (std::size_t i = 0; i < req.chunk_hashes.size(); ++i) {
            const auto idx =
                static_cast<std::size_t>(req.start_chunk_index) + i;
            if (rec.chunks[idx].expected_sha256 != req.chunk_hashes[i]) {
                return {false,
                        ErrorCode::Conflict,
                        "manifest is immutable and hash conflicts",
                        {}};
            }
        }
        return {true,
                ErrorCode::Ok,
                {},
                {rec.file_hash, rec.manifest_present_count, rec.chunk_count}};
    }
    for (std::size_t i = 0; i < req.chunk_hashes.size(); ++i) {
        const auto idx = static_cast<std::size_t>(req.start_chunk_index) + i;
        if (rec.chunks[idx].manifest_present &&
            rec.chunks[idx].expected_sha256 != req.chunk_hashes[i]) {
            return {false,
                    ErrorCode::Conflict,
                    "conflicting SHA-256 for chunk index " +
                        std::to_string(idx),
                    {}};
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
    return {true,
            ErrorCode::Ok,
            {},
            {rec.file_hash, rec.manifest_present_count, rec.chunk_count}};
}

FinalizeManifestResult
InMemoryMetadataStore::finalize_manifest(const Sha512Digest& file_hash) {
    const std::string key = hash_key(file_hash);
    bool transitioned = false;
    ContentState new_state = ContentState::ReadyForUpload;
    FinalizeManifestResult result;

    {
        std::lock_guard<std::mutex> lock(mutex_);
        auto it = contents_.find(key);
        if (it == contents_.end())
            return {false,
                    ErrorCode::NotFound,
                    "content record not registered",
                    {}};
        ContentRecord& rec = it->second;
        if (is_inactive_or_gc_state(rec.state)) {
            return {false,
                    ErrorCode::Conflict,
                    "content is not accepting manifest finalization (state=" +
                        dfg::protocol::content_state_str(rec.state) + ")",
                    {}};
        }
        if (!rec.manifest_sealed) {
            if (rec.manifest_present_count != rec.chunk_count) {
                return {false,
                        ErrorCode::ManifestIncomplete,
                        "manifest incomplete: " +
                            std::to_string(rec.manifest_present_count) + "/" +
                            std::to_string(rec.chunk_count),
                        {}};
            }
            rec.manifest_sealed = true;
            rec.state = ContentState::ReadyForUpload;
            new_state = rec.state;
            transitioned = true;
        }
        result = {true,
                  ErrorCode::Ok,
                  {},
                  {rec.file_hash, rec.state, rec.chunk_count}};
    }
    if (transitioned)
        sync_->on_content_state_changed(file_hash, new_state);
    return result;
}

RecordReplicaResult InMemoryMetadataStore::record_replica_accepted(
    const Sha512Digest& file_hash, uint64_t chunk_index,
    const std::string& node_id, std::size_t required_replicas) {
    const std::string key = hash_key(file_hash);
    bool newly_accepted = false;
    RecordReplicaResult result;

    {
        std::lock_guard<std::mutex> lock(mutex_);
        auto it = contents_.find(key);
        if (it == contents_.end())
            return {false, false, 0, ErrorCode::NotFound,
                    "content record not found"};
        ContentRecord& rec = it->second;
        if (is_inactive_or_gc_state(rec.state)) {
            return {false, false, 0, ErrorCode::Conflict,
                    "content is not accepting chunk updates (state=" +
                        dfg::protocol::content_state_str(rec.state) + ")"};
        }
        if (!rec.manifest_sealed || chunk_index >= rec.chunk_count) {
            return {false, false, 0, ErrorCode::InvalidMetadata,
                    "invalid chunk acceptance target"};
        }
        ChunkRecord& chunk = rec.chunks[static_cast<std::size_t>(chunk_index)];
        if (rec.state == ContentState::Verifying ||
            rec.state == ContentState::Committed) {
            if (chunk.accepted) {
                return {true,
                        true,
                        static_cast<uint32_t>(chunk.accepted_replicas.size()),
                        ErrorCode::Ok,
                        {}};
            }
            return {false, false, 0, ErrorCode::Conflict,
                    "content is no longer accepting chunk uploads"};
        }
        chunk.accepted_replicas.insert(node_id);
        if (rec.state == ContentState::ReadyForUpload)
            rec.state = ContentState::Uploading;
        if (!chunk.accepted &&
            chunk.accepted_replicas.size() >= required_replicas) {
            chunk.accepted = true;
            ++rec.accepted_chunk_count;
            newly_accepted = true;
        }
        result = {true,
                  chunk.accepted,
                  static_cast<uint32_t>(chunk.accepted_replicas.size()),
                  ErrorCode::Ok,
                  {}};
    }
    if (newly_accepted) {
        // TODO(redis): Commit replica/chunk acceptance atomically in Redis
        // before client UPLOAD_ACK.
        sync_->on_chunk_accepted(file_hash, chunk_index);
    }
    return result;
}

BeginVerificationResult
InMemoryMetadataStore::begin_verification(const Sha512Digest& file_hash,
                                          const std::string& owner_head_id,
                                          std::chrono::seconds lease_duration) {
    const std::string key = hash_key(file_hash);
    bool transitioned = false;
    BeginVerificationResult result;

    {
        std::lock_guard<std::mutex> lock(mutex_);
        auto it = contents_.find(key);
        if (it == contents_.end())
            return {BeginVerificationStatus::NotFound,
                    ContentState::RegisteringManifest,
                    "content record not found"};
        ContentRecord& rec = it->second;
        result.state = rec.state;
        if (rec.state == ContentState::Committed)
            return {BeginVerificationStatus::AlreadyCommitted, rec.state, {}};
        if (rec.state == ContentState::VerificationFailed)
            return {BeginVerificationStatus::VerificationFailed, rec.state,
                    rec.failure_reason};
        if (rec.state == ContentState::GcEligible ||
            rec.state == ContentState::Expired ||
            rec.state == ContentState::Deleting ||
            rec.state == ContentState::Deleted || rec.aliases.empty()) {
            return {BeginVerificationStatus::NotReady, rec.state,
                    "content is no longer eligible for verification"};
        }
        const auto now = std::chrono::steady_clock::now();
        if (rec.state == ContentState::Verifying &&
            now < rec.verification_lease_until) {
            return {BeginVerificationStatus::AlreadyVerifying, rec.state, {}};
        }
        if (!rec.manifest_sealed ||
            rec.accepted_chunk_count != rec.chunk_count) {
            return {BeginVerificationStatus::NotReady, rec.state,
                    "not all chunks accepted (" +
                        std::to_string(rec.accepted_chunk_count) + "/" +
                        std::to_string(rec.chunk_count) + ")"};
        }
        rec.state = ContentState::Verifying;
        rec.verification_owner = owner_head_id;
        rec.verification_lease_until = now + lease_duration;
        result = {
            BeginVerificationStatus::Started, ContentState::Verifying, {}};
        transitioned = true;
    }
    if (transitioned)
        sync_->on_content_state_changed(file_hash, ContentState::Verifying);
    return result;
}

bool InMemoryMetadataStore::commit_verified_content(
    const Sha512Digest& file_hash, const std::string& owner_head_id) {
    const std::string key = hash_key(file_hash);
    bool committed = false;
    ContentState new_state = ContentState::Committed;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        auto it = contents_.find(key);
        if (it == contents_.end())
            return false;
        ContentRecord& rec = it->second;
        if (rec.state != ContentState::Verifying ||
            rec.verification_owner != owner_head_id)
            return false;
        rec.state = rec.aliases.empty() ? ContentState::GcEligible
                                        : ContentState::Committed;
        new_state = rec.state;
        rec.verification_owner.clear();
        rec.verification_lease_until = {};
        rec.failure_reason.clear();
        committed = true;
    }
    if (committed) {
        // TODO(redis): Atomically flip content state to COMMITTED in Redis.
        sync_->on_content_state_changed(file_hash, new_state);
    }
    return committed;
}

bool InMemoryMetadataStore::abort_verification(
    const Sha512Digest& file_hash, const std::string& owner_head_id) {
    const std::string key = hash_key(file_hash);
    bool reverted = false;
    ContentState new_state = ContentState::Uploading;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        auto it = contents_.find(key);
        if (it == contents_.end())
            return false;
        ContentRecord& rec = it->second;
        if (rec.state != ContentState::Verifying ||
            rec.verification_owner != owner_head_id)
            return false;
        if (rec.aliases.empty()) {
            rec.state = ContentState::GcEligible;
        } else {
            rec.state = (rec.chunk_count == 0) ? ContentState::ReadyForUpload
                                               : ContentState::Uploading;
        }
        new_state = rec.state;
        rec.verification_owner.clear();
        rec.verification_lease_until = {};
        reverted = true;
    }
    if (reverted)
        sync_->on_content_state_changed(file_hash, new_state);
    return reverted;
}

bool InMemoryMetadataStore::mark_verification_failed(
    const Sha512Digest& file_hash, const std::string& owner_head_id,
    const std::string& reason) {
    const std::string key = hash_key(file_hash);
    bool failed = false;
    ContentState new_state = ContentState::VerificationFailed;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        auto it = contents_.find(key);
        if (it == contents_.end())
            return false;
        ContentRecord& rec = it->second;
        if (rec.state != ContentState::Verifying ||
            rec.verification_owner != owner_head_id)
            return false;
        rec.state = rec.aliases.empty() ? ContentState::GcEligible
                                        : ContentState::VerificationFailed;
        new_state = rec.state;
        rec.verification_owner.clear();
        rec.verification_lease_until = {};
        rec.failure_reason = reason;
        failed = true;
    }
    if (failed)
        sync_->on_content_state_changed(file_hash, new_state);
    return failed;
}

DeleteFileResult
InMemoryMetadataStore::delete_filename(const std::string& file_name) {
    DeleteFileResult result;
    const auto norm_opt = normalize_filename(file_name);
    if (!norm_opt.has_value())
        return result;
    result.normalized_name = *norm_opt;
    Sha512Digest notify_hash{};
    bool marked_gc = false;

    {
        std::lock_guard<std::mutex> lock(mutex_);
        auto fn_it = filenames_.find(*norm_opt);
        if (fn_it == filenames_.end())
            return result;
        result.found = true;
        const std::string key = fn_it->second;
        filenames_.erase(fn_it);
        if (auto content_it = contents_.find(key);
            content_it != contents_.end()) {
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
        // TODO(redis): Schedule async GC sweep across chunk servers once grace
        // period elapses.
        sync_->on_content_state_changed(notify_hash, ContentState::GcEligible);
    }
    return result;
}

} // namespace dfg::metadata
