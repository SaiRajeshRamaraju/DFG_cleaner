#pragma once

#include "network/rpc/rpc_types.hpp"

#include <array>
#include <cstddef>
#include <cstdint>
#include <string>
#include <string_view>
#include <vector>

namespace dfg::protocol {

// Constructs a MessageHeader with DFG_MAGIC and DFG_PROTOCOL_VERSION.
[[nodiscard]] MessageHeader make_header(MsgType type, uint64_t payload_len,
                                        uint16_t flags = 0) noexcept;
// Returns true if magic, version, and flags (must be 0) are valid.
[[nodiscard]] bool validate_header(const MessageHeader& hdr) noexcept;
// Serializes hdr into a 16-byte big-endian wire header.
[[nodiscard]] std::array<uint8_t, RPC_HEADER_SIZE>
encode_header(const MessageHeader& hdr) noexcept;
// Parses a 16-byte big-endian header; returns false if data is null or short.
[[nodiscard]] bool decode_header(const uint8_t* data, std::size_t len,
                                 MessageHeader& out) noexcept;

// Returns a human-readable name for a MsgType value (or "UNKNOWN(n)").
[[nodiscard]] std::string msg_type_str(MsgType t);
[[nodiscard]] std::string msg_type_str(uint8_t t);
// Returns a human-readable name for a ContentState value (or "UNKNOWN(n)").
[[nodiscard]] std::string content_state_str(ContentState s);

// Growable big-endian binary serializer backed by a byte vector.
class ByteWriter {
public:
    // Appends unsigned integers in big-endian byte order.
    void write_u8(uint8_t v);
    void write_u16(uint16_t v);
    void write_u32(uint32_t v);
    void write_u64(uint64_t v);
    // Appends len raw bytes (no-op if len is 0).
    void write_bytes(const void* data, std::size_t len);
    // Appends a u32 length prefix and bytes; throws length_error over uint32.
    void write_string(std::string_view str);

    // Appends all N bytes of arr verbatim.
    template <std::size_t N>
    void write_array(const std::array<uint8_t, N>& arr) {
        write_bytes(arr.data(), N);
    }

    // Returns a read-only view of the accumulated bytes.
    [[nodiscard]] const std::vector<uint8_t>& buffer() const noexcept {
        return buf_;
    }
    // Moves out the accumulated bytes, leaving the writer empty.
    [[nodiscard]] std::vector<uint8_t> take() noexcept {
        return std::move(buf_);
    }

private:
    std::vector<uint8_t> buf_;
};

// Bounds-checked big-endian binary reader.
class ByteReader {
public:
    // Borrows [data, data + len); caller must keep it alive while reading.
    ByteReader(const uint8_t* data, std::size_t len) noexcept
        : data_(data), size_(len) {}

    // Reads big-endian integers; returns false without advancing if short.
    bool read_u8(uint8_t& out) noexcept;
    bool read_u16(uint16_t& out) noexcept;
    bool read_u32(uint32_t& out) noexcept;
    bool read_u64(uint64_t& out) noexcept;
    // Copies len bytes into dst; returns false without advancing if short.
    bool read_bytes(void* dst, std::size_t len) noexcept;
    // Reads a u32-prefixed string up to max_len; false on overflow or short.
    bool read_string(std::string& out, std::size_t max_len = 65536);

    // Reads N bytes into arr; returns false without advancing if short.
    template <std::size_t N>
    bool read_array(std::array<uint8_t, N>& arr) noexcept {
        return read_bytes(arr.data(), N);
    }

    // Returns the number of unread bytes left.
    [[nodiscard]] std::size_t remaining() const noexcept {
        return size_ - pos_;
    }
    // Returns true when all bytes have been consumed.
    [[nodiscard]] bool at_end() const noexcept { return pos_ == size_; }

private:
    const uint8_t* data_;
    std::size_t size_;
    std::size_t pos_ = 0;
};

namespace detail {
// Big-endian 64-bit load/store helpers (caller guarantees 8 valid bytes).
void put_u64_be(uint8_t* dst, uint64_t v) noexcept;
uint64_t get_u64_be(const uint8_t* src) noexcept;
} // namespace detail

// Control-plane codecs.
// encode() serializes big-endian payloads (may throw std::length_error on
// oversized counts or strings). decode() validates field bounds, enum values,
// and exact length, returning false on malformed or trailing bytes.
std::vector<uint8_t> encode(const ErrorPayload& p);
bool decode(const uint8_t* data, std::size_t len, ErrorPayload& out);
std::vector<uint8_t> encode(const GetServerConfigRequest& p);
bool decode(const uint8_t* data, std::size_t len, GetServerConfigRequest& out);
std::vector<uint8_t> encode(const ServerConfigResponse& p);
bool decode(const uint8_t* data, std::size_t len, ServerConfigResponse& out);
std::vector<uint8_t> encode(const HeartbeatRequest& p);
bool decode(const uint8_t* data, std::size_t len, HeartbeatRequest& out);
std::vector<uint8_t> encode(const HeartbeatResponse& p);
bool decode(const uint8_t* data, std::size_t len, HeartbeatResponse& out);
std::vector<uint8_t> encode(const RegisterNodeRequest& p);
bool decode(const uint8_t* data, std::size_t len, RegisterNodeRequest& out);
std::vector<uint8_t> encode(const RegisterNodeResponse& p);
bool decode(const uint8_t* data, std::size_t len, RegisterNodeResponse& out);
std::vector<uint8_t> encode(const RegisterUploadRequest& p);
bool decode(const uint8_t* data, std::size_t len, RegisterUploadRequest& out);
std::vector<uint8_t> encode(const RegisterUploadResponse& p);
bool decode(const uint8_t* data, std::size_t len, RegisterUploadResponse& out);
std::vector<uint8_t> encode(const RegisterManifestPartRequest& p);
bool decode(const uint8_t* data, std::size_t len,
            RegisterManifestPartRequest& out);
std::vector<uint8_t> encode(const RegisterManifestPartResponse& p);
bool decode(const uint8_t* data, std::size_t len,
            RegisterManifestPartResponse& out);
std::vector<uint8_t> encode(const FinalizeManifestRequest& p);
bool decode(const uint8_t* data, std::size_t len, FinalizeManifestRequest& out);
std::vector<uint8_t> encode(const FinalizeManifestResponse& p);
bool decode(const uint8_t* data, std::size_t len,
            FinalizeManifestResponse& out);

// Data-plane & query codecs.
// encode_prefix()/decode_prefix() handle fixed-size binary prefixes without
// allocation; decode_prefix() returns false if data is null or shorter than
// the prefix (extra payload bytes after the prefix are allowed). encode()/
// decode() follow the same contract as the control-plane codecs above.
std::array<uint8_t, UPLOAD_CHUNK_PREFIX_SIZE>
encode_prefix(const UploadChunkPrefix& p) noexcept;
bool decode_prefix(const uint8_t* data, std::size_t len,
                   UploadChunkPrefix& out) noexcept;
std::vector<uint8_t> encode(const UploadAckResponse& p);
bool decode(const uint8_t* data, std::size_t len, UploadAckResponse& out);
std::array<uint8_t, CHUNK_REPLICATION_PREFIX_SIZE>
encode_prefix(const ChunkReplicationPrefix& p) noexcept;
bool decode_prefix(const uint8_t* data, std::size_t len,
                   ChunkReplicationPrefix& out) noexcept;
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

} // namespace dfg::protocol
