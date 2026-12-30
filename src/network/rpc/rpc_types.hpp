#pragma once

#include "utils/crypto/sha256.hpp"

#include <array>
#include <cstddef>
#include <cstdint>
#include <string>
#include <vector>

namespace dfg::protocol {

using dfg::crypto::HashAlgorithm;
using dfg::crypto::Sha256Digest;
using dfg::crypto::Sha512Digest;

constexpr uint32_t DFG_MAGIC = 0xDF610026U;
constexpr uint8_t DFG_PROTOCOL_VERSION = 1;
constexpr std::size_t RPC_HEADER_SIZE = 16;

constexpr uint64_t SMALL_CHUNK_SIZE =
    16ULL * 1024 * 1024; // 16 MiB (files <= 1 GiB)
constexpr uint64_t LARGE_CHUNK_SIZE =
    64ULL * 1024 * 1024; // 64 MiB (files > 1 GiB)
constexpr uint64_t LARGE_FILE_THRESHOLD = 1024ULL * 1024 * 1024; // 1 GiB
constexpr uint64_t DEFAULT_CHUNK_SIZE = SMALL_CHUNK_SIZE;
constexpr uint32_t DEFAULT_MANIFEST_BATCH_SIZE = 4096;
constexpr uint64_t MAX_CONTROL_PAYLOAD_LEN = 16ULL * 1024 * 1024; // 16 MiB
constexpr uint64_t MAX_CHUNK_PAYLOAD_LEN = 64ULL * 1024 * 1024;   // 64 MiB

constexpr std::size_t UPLOAD_CHUNK_PREFIX_SIZE =
    dfg::crypto::SHA512_DIGEST_LEN + sizeof(uint64_t) + sizeof(uint64_t) +
    sizeof(uint64_t); // 88 bytes
constexpr std::size_t CHUNK_REPLICATION_PREFIX_SIZE =
    dfg::crypto::SHA512_DIGEST_LEN + sizeof(uint64_t) +
    dfg::crypto::SHA256_DIGEST_LEN + sizeof(uint64_t) +
    sizeof(uint64_t); // 120 bytes
constexpr std::size_t DOWNLOAD_RESP_PREFIX_SIZE = sizeof(uint64_t);

enum class MsgType : uint8_t {
    PING = 0x00,
    PONG = 0x01,
    GET_SERVER_CONFIG = 0x02,
    SERVER_CONFIG_RESP = 0x03,
    HEARTBEAT = 0x04,
    HEARTBEAT_ACK = 0x05,

    REGISTER_UPLOAD = 0x10,
    REGISTER_UPLOAD_ACK = 0x11,
    GET_METADATA = 0x12,
    METADATA_RESP = 0x13,
    REGISTER_MANIFEST_PART = 0x14,
    REGISTER_MANIFEST_PART_ACK = 0x15,
    FINALIZE_MANIFEST = 0x16,
    FINALIZE_MANIFEST_ACK = 0x17,
    GET_UPLOAD_STATUS = 0x18,
    UPLOAD_STATUS_RESP = 0x19,
    COMPLETE_UPLOAD = 0x1A,
    COMPLETE_UPLOAD_ACK = 0x1B,
    LIST_FILES = 0x1C,
    LIST_FILES_RESP = 0x1D,
    REGISTER_NODE = 0x1E,
    REGISTER_NODE_ACK = 0x1F,

    UPLOAD_CHUNK = 0x20,
    UPLOAD_ACK = 0x21,
    CHUNK_REPLICATION = 0x22,
    CHUNK_ACCEPTED = 0x23,
    DOWNLOAD_CHUNK = 0x24,
    DOWNLOAD_RESP = 0x25,
    CHUNK_ALREADY_PRESENT = 0x26,
    REPAIR_CHUNK = 0x27,
    DELETE_CHUNK = 0x28,
    DELETE_CHUNK_ACK = 0x29,

    DELETE_FILE = 0x30,
    DELETE_ACK = 0x31,

    FILE_ALREADY_EXISTS = 0xF0,
    SERVER_BUSY = 0xF1,
    METADATA_UNAVAILABLE = 0xF2,
    ERROR_RESP = 0xFF
};

enum class ContentState : uint8_t {
    RegisteringManifest = 1,
    ReadyForUpload = 2,
    Uploading = 3,
    Verifying = 4,
    Committed = 5,
    VerificationFailed = 6,
    Expired = 7,
    GcEligible = 8,
    Deleting = 9,
    Deleted = 10
};

enum class RegisterOutcome : uint8_t {
    Created = 1,
    Resumed = 2,
    DedupCommitted = 3,
    WaitingForContent = 4
};

enum class ErrorCode : uint16_t {
    Ok = 0,
    InvalidFrame = 1,
    InvalidMetadata = 2,
    Conflict = 3,
    NotFound = 4,
    ManifestIncomplete = 5,
    ChecksumMismatch = 6,
    SizeMismatch = 7,
    StorageError = 8,
    ReplicaFailure = 9,
    ServerBusy = 10,
    MetadataUnavailable = 11,
    InternalError = 12
};

struct MessageHeader {
    uint32_t magic = DFG_MAGIC;
    uint8_t version = DFG_PROTOCOL_VERSION;
    uint8_t msg_type = 0;
    uint16_t flags = 0;
    uint64_t payload_len = 0;
};

struct ErrorPayload {
    ErrorCode code = ErrorCode::InternalError;
    std::string message;
};

struct GetServerConfigRequest {
    uint64_t file_size_bytes = 0;
};

struct ServerConfigResponse {
    uint64_t chunk_size_bytes = SMALL_CHUNK_SIZE;
    uint32_t max_manifest_batch_size = DEFAULT_MANIFEST_BATCH_SIZE;
    uint32_t max_parallel_connections = 4;
    uint64_t max_chunk_size_bytes = MAX_CHUNK_PAYLOAD_LEN;
};

struct HeartbeatRequest {
    std::string node_id;
};

struct HeartbeatResponse {
    bool registered = false;
    uint32_t next_interval_ms = 0;
};

struct NodeEndpoint {
    std::string node_id;
    std::string host;
    uint16_t port = 0;
};

struct RegisterNodeRequest {
    std::string node_id;
    std::string host;
    uint16_t port = 0;
};

struct RegisterNodeResponse {
    bool accepted = false;
    std::string node_id;
};

struct RegisterUploadRequest {
    std::string file_name;
    uint64_t file_size_bytes = 0;
    Sha512Digest file_hash{};
    uint64_t chunk_count = 0;
    uint64_t chunk_size_bytes = DEFAULT_CHUNK_SIZE;
    HashAlgorithm file_hash_algo = HashAlgorithm::Sha512;
    HashAlgorithm chunk_hash_algo = HashAlgorithm::Sha256;
};

struct RegisterUploadResponse {
    RegisterOutcome outcome = RegisterOutcome::Created;
    ContentState state = ContentState::RegisteringManifest;
    Sha512Digest file_hash{};
    std::string assigned_head_id;
    uint64_t chunk_size_bytes = DEFAULT_CHUNK_SIZE;
    uint64_t chunk_count = 0;
};

struct RegisterManifestPartRequest {
    Sha512Digest file_hash{};
    uint64_t start_chunk_index = 0;
    std::vector<Sha256Digest> chunk_hashes;
};

struct RegisterManifestPartResponse {
    Sha512Digest file_hash{};
    uint64_t registered_count = 0;
    uint64_t total_chunk_count = 0;
};

struct FinalizeManifestRequest {
    Sha512Digest file_hash{};
};

struct FinalizeManifestResponse {
    Sha512Digest file_hash{};
    ContentState state = ContentState::ReadyForUpload;
    uint64_t chunk_count = 0;
};

// Fixed 88-byte prefix for UPLOAD_CHUNK (file_hash_sha512 MUST be first).
struct UploadChunkPrefix {
    Sha512Digest file_hash{};
    uint64_t order_id = 0;
    uint64_t file_size = 0;
    uint64_t chunk_size = 0;
};

struct UploadAckResponse {
    Sha512Digest file_hash{};
    uint64_t chunk_index = 0;
    uint32_t accepted_replicas = 0;
};

// Fixed 120-byte prefix for CHUNK_REPLICATION.
struct ChunkReplicationPrefix {
    Sha512Digest file_hash{};
    uint64_t order_id = 0;
    Sha256Digest expected_sha256{};
    uint64_t file_size = 0;
    uint64_t chunk_size = 0;
};

struct ChunkAckPayload {
    Sha512Digest file_hash{};
    uint64_t chunk_index = 0;
    Sha256Digest verified_sha256{};
};

struct DownloadChunkRequest {
    Sha512Digest file_hash{};
    uint64_t chunk_index = 0;
};

struct RepairChunkRequest {
    Sha512Digest file_hash{};
    uint64_t chunk_index = 0;
    Sha256Digest expected_sha256{};
    uint64_t expected_size = 0;
    std::string source_host;
    uint16_t source_port = 0;
};

struct DeleteChunkRequest {
    Sha512Digest file_hash{};
    uint64_t chunk_index = 0;
};

struct ChunkRange {
    uint64_t start = 0;
    uint64_t count = 0;
};

struct GetUploadStatusRequest {
    Sha512Digest file_hash{};
};

struct UploadStatusResponse {
    Sha512Digest file_hash{};
    ContentState state = ContentState::RegisteringManifest;
    uint64_t chunk_count = 0;
    uint64_t accepted_count = 0;
    std::vector<ChunkRange> missing_manifest_ranges;
    std::vector<ChunkRange> missing_chunks;
    std::string message;
};

struct CompleteUploadRequest {
    Sha512Digest file_hash{};
};

struct CompleteUploadResponse {
    Sha512Digest file_hash{};
    ContentState state = ContentState::Verifying;
};

struct GetMetadataRequest {
    std::string file_name;
};

struct ChunkLocationInfo {
    uint64_t chunk_index = 0;
    uint64_t expected_size = 0;
    Sha256Digest expected_sha256{};
    std::vector<NodeEndpoint> replicas;
};

struct MetadataResponse {
    std::string file_name;
    Sha512Digest file_hash{};
    uint64_t file_size_bytes = 0;
    uint64_t chunk_size_bytes = DEFAULT_CHUNK_SIZE;
    std::vector<ChunkLocationInfo> chunks;
};

struct ListFilesRequest {
    uint32_t limit = 40;
    std::string cursor;
};

struct FileSummary {
    std::string file_name;
    Sha512Digest file_hash{};
    uint64_t file_size_bytes = 0;
};

struct ListFilesResponse {
    std::vector<FileSummary> files;
    std::string next_cursor;
};

struct DeleteFileRequest {
    std::string file_name;
};

struct DeleteFileResponse {
    std::string file_name;
    bool gc_eligible = false;
};

} // namespace dfg::protocol
