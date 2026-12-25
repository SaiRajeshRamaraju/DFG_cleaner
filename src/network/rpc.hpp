#pragma once

#include "../utils/sha256.hpp"
#include "socket.hpp"

#include <array>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

namespace dfg::protocol {

using dfg::crypto::HashAlgorithm;
using dfg::crypto::Sha256Digest;
using dfg::crypto::Sha512Digest;

constexpr uint32_t DFG_MAGIC = 0xDF610026U;
constexpr uint8_t DFG_PROTOCOL_VERSION = 1;
constexpr std::size_t RPC_HEADER_SIZE = 16;

constexpr uint64_t DEFAULT_CHUNK_SIZE = 16ULL * 1024 * 1024; // 16 MiB
constexpr uint32_t DEFAULT_MANIFEST_BATCH_SIZE = 4096;
constexpr uint64_t MAX_CONTROL_PAYLOAD_LEN = 16ULL * 1024 * 1024; // 16 MiB
constexpr uint64_t MAX_CHUNK_PAYLOAD_LEN = 64ULL * 1024 * 1024;   // 64 MiB

constexpr std::size_t UPLOAD_CHUNK_PREFIX_SIZE =
    dfg::crypto::SHA512_DIGEST_LEN + sizeof(uint64_t) + sizeof(uint64_t) + sizeof(uint64_t); // 88 bytes
constexpr std::size_t CHUNK_REPLICATION_PREFIX_SIZE =
    dfg::crypto::SHA512_DIGEST_LEN + sizeof(uint64_t) +
    dfg::crypto::SHA256_DIGEST_LEN + sizeof(uint64_t) + sizeof(uint64_t); // 120 bytes
constexpr std::size_t DOWNLOAD_RESP_PREFIX_SIZE = sizeof(uint64_t);

enum class MsgType : uint8_t {
    PING = 0x00,
    PONG = 0x01,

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

[[nodiscard]] MessageHeader make_header(MsgType type, uint64_t payload_len, uint16_t flags = 0) noexcept;
[[nodiscard]] bool validate_header(const MessageHeader& hdr) noexcept;
[[nodiscard]] std::array<uint8_t, RPC_HEADER_SIZE> encode_header(const MessageHeader& hdr) noexcept;
[[nodiscard]] bool decode_header(const uint8_t* data, std::size_t len, MessageHeader& out) noexcept;

[[nodiscard]] std::string msg_type_str(MsgType t);
[[nodiscard]] std::string msg_type_str(uint8_t t);
[[nodiscard]] std::string content_state_str(ContentState s);

/**
 * Bounds-checked big-endian binary writer.
 */
class ByteWriter {
public:
    void write_u8(uint8_t v);
    void write_u16(uint16_t v);
    void write_u32(uint32_t v);
    void write_u64(uint64_t v);
    void write_bytes(const void* data, std::size_t len);
    void write_string(std::string_view str);

    template <std::size_t N>
    void write_array(const std::array<uint8_t, N>& arr) {
        write_bytes(arr.data(), N);
    }

    [[nodiscard]] const std::vector<uint8_t>& buffer() const noexcept { return buf_; }
    [[nodiscard]] std::vector<uint8_t> take() noexcept { return std::move(buf_); }

private:
    std::vector<uint8_t> buf_;
};

/**
 * Bounds-checked big-endian binary reader.
 */
class ByteReader {
public:
    ByteReader(const uint8_t* data, std::size_t len) noexcept
        : data_(data), size_(len) {}

    bool read_u8(uint8_t& out) noexcept;
    bool read_u16(uint16_t& out) noexcept;
    bool read_u32(uint32_t& out) noexcept;
    bool read_u64(uint64_t& out) noexcept;
    bool read_bytes(void* dst, std::size_t len) noexcept;
    bool read_string(std::string& out, std::size_t max_len = 65536);

    template <std::size_t N>
    bool read_array(std::array<uint8_t, N>& arr) noexcept {
        return read_bytes(arr.data(), N);
    }

    [[nodiscard]] std::size_t remaining() const noexcept { return size_ - pos_; }
    [[nodiscard]] bool at_end() const noexcept { return pos_ == size_; }

private:
    const uint8_t* data_;
    std::size_t size_;
    std::size_t pos_ = 0;
};

// --- Control & Data Plane RPC Payloads ---

struct ErrorPayload {
    ErrorCode code = ErrorCode::InternalError;
    std::string message;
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

// --- Encode / Decode Helpers ---

std::vector<uint8_t> encode(const ErrorPayload& p);
bool decode(const uint8_t* data, std::size_t len, ErrorPayload& out);

std::vector<uint8_t> encode(const RegisterNodeRequest& p);
bool decode(const uint8_t* data, std::size_t len, RegisterNodeRequest& out);

std::vector<uint8_t> encode(const RegisterNodeResponse& p);
bool decode(const uint8_t* data, std::size_t len, RegisterNodeResponse& out);

std::vector<uint8_t> encode(const RegisterUploadRequest& p);
bool decode(const uint8_t* data, std::size_t len, RegisterUploadRequest& out);

std::vector<uint8_t> encode(const RegisterUploadResponse& p);
bool decode(const uint8_t* data, std::size_t len, RegisterUploadResponse& out);

std::vector<uint8_t> encode(const RegisterManifestPartRequest& p);
bool decode(const uint8_t* data, std::size_t len, RegisterManifestPartRequest& out);

std::vector<uint8_t> encode(const RegisterManifestPartResponse& p);
bool decode(const uint8_t* data, std::size_t len, RegisterManifestPartResponse& out);

std::vector<uint8_t> encode(const FinalizeManifestRequest& p);
bool decode(const uint8_t* data, std::size_t len, FinalizeManifestRequest& out);

std::vector<uint8_t> encode(const FinalizeManifestResponse& p);
bool decode(const uint8_t* data, std::size_t len, FinalizeManifestResponse& out);

std::array<uint8_t, UPLOAD_CHUNK_PREFIX_SIZE> encode_prefix(const UploadChunkPrefix& p) noexcept;
bool decode_prefix(const uint8_t* data, std::size_t len, UploadChunkPrefix& out) noexcept;

std::vector<uint8_t> encode(const UploadAckResponse& p);
bool decode(const uint8_t* data, std::size_t len, UploadAckResponse& out);

std::array<uint8_t, CHUNK_REPLICATION_PREFIX_SIZE> encode_prefix(const ChunkReplicationPrefix& p) noexcept;
bool decode_prefix(const uint8_t* data, std::size_t len, ChunkReplicationPrefix& out) noexcept;

std::vector<uint8_t> encode(const ChunkAckPayload& p);
bool decode(const uint8_t* data, std::size_t len, ChunkAckPayload& out);

std::vector<uint8_t> encode(const DownloadChunkRequest& p);
bool decode(const uint8_t* data, std::size_t len, DownloadChunkRequest& out);

std::vector<uint8_t> encode(const RepairChunkRequest& p);
bool decode(const uint8_t* data, std::size_t len, RepairChunkRequest& out);

std::vector<uint8_t> encode(const DeleteChunkRequest& p);
bool decode(const uint8_t* data, std::size_t len, DeleteChunkRequest& out);

std::vector<uint8_t> encode(const GetUploadStatusRequest& p);
bool decode(const uint8_t* data, std::size_t len, GetUploadStatusRequest& out);

std::vector<uint8_t> encode(const UploadStatusResponse& p);
bool decode(const uint8_t* data, std::size_t len, UploadStatusResponse& out);

std::vector<uint8_t> encode(const CompleteUploadRequest& p);
bool decode(const uint8_t* data, std::size_t len, CompleteUploadRequest& out);

std::vector<uint8_t> encode(const CompleteUploadResponse& p);
bool decode(const uint8_t* data, std::size_t len, CompleteUploadResponse& out);

std::vector<uint8_t> encode(const GetMetadataRequest& p);
bool decode(const uint8_t* data, std::size_t len, GetMetadataRequest& out);

std::vector<uint8_t> encode(const MetadataResponse& p);
bool decode(const uint8_t* data, std::size_t len, MetadataResponse& out);

std::vector<uint8_t> encode(const ListFilesRequest& p);
bool decode(const uint8_t* data, std::size_t len, ListFilesRequest& out);

std::vector<uint8_t> encode(const ListFilesResponse& p);
bool decode(const uint8_t* data, std::size_t len, ListFilesResponse& out);

std::vector<uint8_t> encode(const DeleteFileRequest& p);
bool decode(const uint8_t* data, std::size_t len, DeleteFileRequest& out);

std::vector<uint8_t> encode(const DeleteFileResponse& p);
bool decode(const uint8_t* data, std::size_t len, DeleteFileResponse& out);

// --- Framed RPC helpers ---

bool send_frame(dfg::net::TcpStream& stream,
                MsgType type,
                const void* payload,
                std::size_t payload_len,
                int timeout_ms = 10000);

inline bool send_frame(dfg::net::TcpStream& stream,
                       MsgType type,
                       const std::vector<uint8_t>& payload = {},
                       int timeout_ms = 10000) {
    return send_frame(stream, type, payload.data(), payload.size(), timeout_ms);
}

bool recv_frame(dfg::net::TcpStream& stream,
                MessageHeader& header_out,
                std::vector<uint8_t>& payload_out,
                uint64_t max_payload_len = MAX_CONTROL_PAYLOAD_LEN,
                int timeout_ms = 10000);

} // namespace dfg::protocol
