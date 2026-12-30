#pragma once

#include "network/rpc/rpc_types.hpp"

#include <array>
#include <cstddef>
#include <cstdint>
#include <string>
#include <string_view>
#include <vector>

namespace dfg::protocol {

[[nodiscard]] MessageHeader make_header(MsgType type, uint64_t payload_len,
                                        uint16_t flags = 0) noexcept;
[[nodiscard]] bool validate_header(const MessageHeader& hdr) noexcept;
[[nodiscard]] std::array<uint8_t, RPC_HEADER_SIZE>
encode_header(const MessageHeader& hdr) noexcept;
[[nodiscard]] bool decode_header(const uint8_t* data, std::size_t len,
                                 MessageHeader& out) noexcept;

[[nodiscard]] std::string msg_type_str(MsgType t);
[[nodiscard]] std::string msg_type_str(uint8_t t);
[[nodiscard]] std::string content_state_str(ContentState s);

// Bounds-checked big-endian binary writer.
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

    [[nodiscard]] const std::vector<uint8_t>& buffer() const noexcept {
        return buf_;
    }
    [[nodiscard]] std::vector<uint8_t> take() noexcept {
        return std::move(buf_);
    }

private:
    std::vector<uint8_t> buf_;
};

// Bounds-checked big-endian binary reader.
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

    [[nodiscard]] std::size_t remaining() const noexcept {
        return size_ - pos_;
    }
    [[nodiscard]] bool at_end() const noexcept { return pos_ == size_; }

private:
    const uint8_t* data_;
    std::size_t size_;
    std::size_t pos_ = 0;
};

namespace detail {
void put_u64_be(uint8_t* dst, uint64_t v) noexcept;
uint64_t get_u64_be(const uint8_t* src) noexcept;
} // namespace detail

// Control-plane codecs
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

// Data-plane & query codecs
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
