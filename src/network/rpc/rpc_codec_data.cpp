#include "network/rpc/rpc_codec.hpp"

#include <cstring>
#include <limits>
#include <stdexcept>

namespace dfg::protocol {
namespace {

// Returns true if v is within the defined ContentState range.
bool is_valid_content_state(uint8_t v) noexcept {
    return v >= static_cast<uint8_t>(ContentState::RegisteringManifest) &&
           v <= static_cast<uint8_t>(ContentState::Deleted);
}

constexpr std::size_t MAX_ENCODED_STRING = 4096;
constexpr std::size_t MAX_RANGES_COUNT = 65536;
constexpr std::size_t MAX_REPLICAS_PER_CHUNK = 64;
constexpr std::size_t MAX_METADATA_CHUNKS = 262144;
constexpr std::size_t MAX_LIST_FILES = 4096;

} // namespace

std::array<uint8_t, UPLOAD_CHUNK_PREFIX_SIZE>
encode_prefix(const UploadChunkPrefix& p) noexcept {
    std::array<uint8_t, UPLOAD_CHUNK_PREFIX_SIZE> out{};
    std::memcpy(out.data(), p.file_hash.data(), p.file_hash.size());
    detail::put_u64_be(out.data() + 64, p.order_id);
    detail::put_u64_be(out.data() + 72, p.file_size);
    detail::put_u64_be(out.data() + 80, p.chunk_size);
    return out;
}

bool decode_prefix(const uint8_t* data, std::size_t len,
                   UploadChunkPrefix& out) noexcept {
    if (data == nullptr || len < UPLOAD_CHUNK_PREFIX_SIZE)
        return false;
    std::memcpy(out.file_hash.data(), data, out.file_hash.size());
    out.order_id = detail::get_u64_be(data + 64);
    out.file_size = detail::get_u64_be(data + 72);
    out.chunk_size = detail::get_u64_be(data + 80);
    return true;
}

std::vector<uint8_t> encode(const UploadAckResponse& p) {
    ByteWriter w;
    w.write_array(p.file_hash);
    w.write_u64(p.chunk_index);
    w.write_u32(p.accepted_replicas);
    return w.take();
}

bool decode(const uint8_t* data, std::size_t len, UploadAckResponse& out) {
    ByteReader r(data, len);
    return r.read_array(out.file_hash) && r.read_u64(out.chunk_index) &&
           r.read_u32(out.accepted_replicas) && r.at_end();
}

std::array<uint8_t, CHUNK_REPLICATION_PREFIX_SIZE>
encode_prefix(const ChunkReplicationPrefix& p) noexcept {
    std::array<uint8_t, CHUNK_REPLICATION_PREFIX_SIZE> out{};
    std::memcpy(out.data(), p.file_hash.data(), p.file_hash.size());
    detail::put_u64_be(out.data() + 64, p.order_id);
    std::memcpy(out.data() + 72, p.expected_sha256.data(),
                p.expected_sha256.size());
    detail::put_u64_be(out.data() + 104, p.file_size);
    detail::put_u64_be(out.data() + 112, p.chunk_size);
    return out;
}

bool decode_prefix(const uint8_t* data, std::size_t len,
                   ChunkReplicationPrefix& out) noexcept {
    if (data == nullptr || len < CHUNK_REPLICATION_PREFIX_SIZE)
        return false;
    std::memcpy(out.file_hash.data(), data, out.file_hash.size());
    out.order_id = detail::get_u64_be(data + 64);
    std::memcpy(out.expected_sha256.data(), data + 72,
                out.expected_sha256.size());
    out.file_size = detail::get_u64_be(data + 104);
    out.chunk_size = detail::get_u64_be(data + 112);
    return true;
}

std::vector<uint8_t> encode(const ChunkAckPayload& p) {
    ByteWriter w;
    w.write_array(p.file_hash);
    w.write_u64(p.chunk_index);
    w.write_array(p.verified_sha256);
    return w.take();
}

bool decode(const uint8_t* data, std::size_t len, ChunkAckPayload& out) {
    ByteReader r(data, len);
    return r.read_array(out.file_hash) && r.read_u64(out.chunk_index) &&
           r.read_array(out.verified_sha256) && r.at_end();
}

std::vector<uint8_t> encode(const DownloadChunkRequest& p) {
    ByteWriter w;
    w.write_array(p.file_hash);
    w.write_u64(p.chunk_index);
    return w.take();
}

bool decode(const uint8_t* data, std::size_t len, DownloadChunkRequest& out) {
    ByteReader r(data, len);
    return r.read_array(out.file_hash) && r.read_u64(out.chunk_index) &&
           r.at_end();
}

std::vector<uint8_t> encode(const RepairChunkRequest& p) {
    ByteWriter w;
    w.write_array(p.file_hash);
    w.write_u64(p.chunk_index);
    w.write_array(p.expected_sha256);
    w.write_u64(p.expected_size);
    w.write_string(p.source_host);
    w.write_u16(p.source_port);
    return w.take();
}

bool decode(const uint8_t* data, std::size_t len, RepairChunkRequest& out) {
    ByteReader r(data, len);
    return r.read_array(out.file_hash) && r.read_u64(out.chunk_index) &&
           r.read_array(out.expected_sha256) && r.read_u64(out.expected_size) &&
           r.read_string(out.source_host, 256) && r.read_u16(out.source_port) &&
           r.at_end();
}

std::vector<uint8_t> encode(const DeleteChunkRequest& p) {
    ByteWriter w;
    w.write_array(p.file_hash);
    w.write_u64(p.chunk_index);
    return w.take();
}

bool decode(const uint8_t* data, std::size_t len, DeleteChunkRequest& out) {
    ByteReader r(data, len);
    return r.read_array(out.file_hash) && r.read_u64(out.chunk_index) &&
           r.at_end();
}

std::vector<uint8_t> encode(const GetUploadStatusRequest& p) {
    ByteWriter w;
    w.write_array(p.file_hash);
    return w.take();
}

bool decode(const uint8_t* data, std::size_t len, GetUploadStatusRequest& out) {
    ByteReader r(data, len);
    return r.read_array(out.file_hash) && r.at_end();
}

std::vector<uint8_t> encode(const UploadStatusResponse& p) {
    ByteWriter w;
    w.write_array(p.file_hash);
    w.write_u8(static_cast<uint8_t>(p.state));
    w.write_u64(p.chunk_count);
    w.write_u64(p.accepted_count);
    if (p.missing_manifest_ranges.size() >
            std::numeric_limits<uint32_t>::max() ||
        p.missing_chunks.size() > std::numeric_limits<uint32_t>::max()) {
        throw std::length_error("upload status range count exceeds uint32");
    }
    w.write_u32(static_cast<uint32_t>(p.missing_manifest_ranges.size()));
    for (const auto& rg : p.missing_manifest_ranges) {
        w.write_u64(rg.start);
        w.write_u64(rg.count);
    }
    w.write_u32(static_cast<uint32_t>(p.missing_chunks.size()));
    for (const auto& rg : p.missing_chunks) {
        w.write_u64(rg.start);
        w.write_u64(rg.count);
    }
    w.write_string(p.message);
    return w.take();
}

bool decode(const uint8_t* data, std::size_t len, UploadStatusResponse& out) {
    ByteReader r(data, len);
    uint8_t state = 0;
    uint32_t mr_count = 0;
    uint32_t mc_count = 0;
    if (!r.read_array(out.file_hash) || !r.read_u8(state) ||
        !is_valid_content_state(state) || !r.read_u64(out.chunk_count) ||
        !r.read_u64(out.accepted_count) || !r.read_u32(mr_count) ||
        mr_count > MAX_RANGES_COUNT) {
        return false;
    }
    out.state = static_cast<ContentState>(state);
    out.missing_manifest_ranges.resize(mr_count);
    for (uint32_t i = 0; i < mr_count; ++i) {
        if (!r.read_u64(out.missing_manifest_ranges[i].start) ||
            !r.read_u64(out.missing_manifest_ranges[i].count)) {
            return false;
        }
    }
    if (!r.read_u32(mc_count) || mc_count > MAX_RANGES_COUNT) {
        return false;
    }
    out.missing_chunks.resize(mc_count);
    for (uint32_t i = 0; i < mc_count; ++i) {
        if (!r.read_u64(out.missing_chunks[i].start) ||
            !r.read_u64(out.missing_chunks[i].count)) {
            return false;
        }
    }
    return r.read_string(out.message, MAX_ENCODED_STRING) && r.at_end();
}

std::vector<uint8_t> encode(const CompleteUploadRequest& p) {
    ByteWriter w;
    w.write_array(p.file_hash);
    return w.take();
}

bool decode(const uint8_t* data, std::size_t len, CompleteUploadRequest& out) {
    ByteReader r(data, len);
    return r.read_array(out.file_hash) && r.at_end();
}

std::vector<uint8_t> encode(const CompleteUploadResponse& p) {
    ByteWriter w;
    w.write_array(p.file_hash);
    w.write_u8(static_cast<uint8_t>(p.state));
    return w.take();
}

bool decode(const uint8_t* data, std::size_t len, CompleteUploadResponse& out) {
    ByteReader r(data, len);
    uint8_t state = 0;
    if (!r.read_array(out.file_hash) || !r.read_u8(state) ||
        !is_valid_content_state(state) || !r.at_end()) {
        return false;
    }
    out.state = static_cast<ContentState>(state);
    return true;
}

std::vector<uint8_t> encode(const GetMetadataRequest& p) {
    ByteWriter w;
    w.write_string(p.file_name);
    return w.take();
}

bool decode(const uint8_t* data, std::size_t len, GetMetadataRequest& out) {
    ByteReader r(data, len);
    return r.read_string(out.file_name, 1024) && r.at_end();
}

std::vector<uint8_t> encode(const MetadataResponse& p) {
    if (p.chunks.size() > std::numeric_limits<uint32_t>::max()) {
        throw std::length_error("metadata chunk count exceeds uint32");
    }
    ByteWriter w;
    w.write_string(p.file_name);
    w.write_array(p.file_hash);
    w.write_u64(p.file_size_bytes);
    w.write_u64(p.chunk_size_bytes);
    w.write_u32(static_cast<uint32_t>(p.chunks.size()));
    for (const auto& c : p.chunks) {
        if (c.replicas.size() > std::numeric_limits<uint16_t>::max()) {
            throw std::length_error("metadata replica count exceeds uint16");
        }
        w.write_u64(c.chunk_index);
        w.write_u64(c.expected_size);
        w.write_array(c.expected_sha256);
        w.write_u16(static_cast<uint16_t>(c.replicas.size()));
        for (const auto& rep : c.replicas) {
            w.write_string(rep.node_id);
            w.write_string(rep.host);
            w.write_u16(rep.port);
        }
    }
    return w.take();
}

bool decode(const uint8_t* data, std::size_t len, MetadataResponse& out) {
    ByteReader r(data, len);
    uint32_t chunk_count = 0;
    if (!r.read_string(out.file_name, 1024) || !r.read_array(out.file_hash) ||
        !r.read_u64(out.file_size_bytes) || !r.read_u64(out.chunk_size_bytes) ||
        !r.read_u32(chunk_count) || chunk_count > MAX_METADATA_CHUNKS) {
        return false;
    }
    out.chunks.resize(chunk_count);
    for (uint32_t i = 0; i < chunk_count; ++i) {
        auto& c = out.chunks[i];
        uint16_t rep_count = 0;
        if (!r.read_u64(c.chunk_index) || !r.read_u64(c.expected_size) ||
            !r.read_array(c.expected_sha256) || !r.read_u16(rep_count) ||
            rep_count > MAX_REPLICAS_PER_CHUNK) {
            return false;
        }
        c.replicas.resize(rep_count);
        for (uint16_t j = 0; j < rep_count; ++j) {
            if (!r.read_string(c.replicas[j].node_id, 256) ||
                !r.read_string(c.replicas[j].host, 256) ||
                !r.read_u16(c.replicas[j].port)) {
                return false;
            }
        }
    }
    return r.at_end();
}

std::vector<uint8_t> encode(const ListFilesRequest& p) {
    ByteWriter w;
    w.write_u32(p.limit);
    w.write_string(p.cursor);
    return w.take();
}

bool decode(const uint8_t* data, std::size_t len, ListFilesRequest& out) {
    ByteReader r(data, len);
    return r.read_u32(out.limit) && r.read_string(out.cursor, 1024) &&
           r.at_end();
}

std::vector<uint8_t> encode(const ListFilesResponse& p) {
    if (p.files.size() > std::numeric_limits<uint32_t>::max()) {
        throw std::length_error("list files count exceeds uint32");
    }
    ByteWriter w;
    w.write_u32(static_cast<uint32_t>(p.files.size()));
    for (const auto& f : p.files) {
        w.write_string(f.file_name);
        w.write_array(f.file_hash);
        w.write_u64(f.file_size_bytes);
    }
    w.write_string(p.next_cursor);
    return w.take();
}

bool decode(const uint8_t* data, std::size_t len, ListFilesResponse& out) {
    ByteReader r(data, len);
    uint32_t count = 0;
    if (!r.read_u32(count) || count > MAX_LIST_FILES) {
        return false;
    }
    out.files.resize(count);
    for (uint32_t i = 0; i < count; ++i) {
        if (!r.read_string(out.files[i].file_name, 1024) ||
            !r.read_array(out.files[i].file_hash) ||
            !r.read_u64(out.files[i].file_size_bytes)) {
            return false;
        }
    }
    return r.read_string(out.next_cursor, 1024) && r.at_end();
}

std::vector<uint8_t> encode(const DeleteFileRequest& p) {
    ByteWriter w;
    w.write_string(p.file_name);
    return w.take();
}

bool decode(const uint8_t* data, std::size_t len, DeleteFileRequest& out) {
    ByteReader r(data, len);
    return r.read_string(out.file_name, 1024) && r.at_end();
}

std::vector<uint8_t> encode(const DeleteFileResponse& p) {
    ByteWriter w;
    w.write_string(p.file_name);
    w.write_u8(p.gc_eligible ? 1 : 0);
    return w.take();
}

bool decode(const uint8_t* data, std::size_t len, DeleteFileResponse& out) {
    ByteReader r(data, len);
    uint8_t gc = 0;
    if (!r.read_string(out.file_name, 1024) || !r.read_u8(gc) || !r.at_end()) {
        return false;
    }
    out.gc_eligible = (gc != 0);
    return true;
}

} // namespace dfg::protocol
