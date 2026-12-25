#include "rpc.hpp"

#include <cstring>

namespace dfg::protocol {
namespace {

void put_u16_be(uint8_t* dst, uint16_t v) noexcept {
    dst[0] = static_cast<uint8_t>((v >> 8) & 0xFF);
    dst[1] = static_cast<uint8_t>(v & 0xFF);
}

void put_u32_be(uint8_t* dst, uint32_t v) noexcept {
    dst[0] = static_cast<uint8_t>((v >> 24) & 0xFF);
    dst[1] = static_cast<uint8_t>((v >> 16) & 0xFF);
    dst[2] = static_cast<uint8_t>((v >> 8) & 0xFF);
    dst[3] = static_cast<uint8_t>(v & 0xFF);
}

void put_u64_be(uint8_t* dst, uint64_t v) noexcept {
    for (int i = 0; i < 8; ++i) {
        dst[i] = static_cast<uint8_t>((v >> (56 - 8 * i)) & 0xFF);
    }
}

uint16_t get_u16_be(const uint8_t* src) noexcept {
    return static_cast<uint16_t>((static_cast<uint16_t>(src[0]) << 8) |
                                 static_cast<uint16_t>(src[1]));
}

uint32_t get_u32_be(const uint8_t* src) noexcept {
    return (static_cast<uint32_t>(src[0]) << 24) |
           (static_cast<uint32_t>(src[1]) << 16) |
           (static_cast<uint32_t>(src[2]) << 8) |
           static_cast<uint32_t>(src[3]);
}

uint64_t get_u64_be(const uint8_t* src) noexcept {
    uint64_t v = 0;
    for (int i = 0; i < 8; ++i) {
        v = (v << 8) | static_cast<uint64_t>(src[i]);
    }
    return v;
}

constexpr std::size_t MAX_ENCODED_STRING = 4096;
constexpr std::size_t MAX_MANIFEST_PART_COUNT = 65536;
constexpr std::size_t MAX_RANGES_COUNT = 65536;
constexpr std::size_t MAX_REPLICAS_PER_CHUNK = 64;
constexpr std::size_t MAX_METADATA_CHUNKS = 262144;
constexpr std::size_t MAX_LIST_FILES = 4096;

} // namespace

// --- Header ---

MessageHeader make_header(MsgType type, uint64_t payload_len, uint16_t flags) noexcept {
    MessageHeader hdr{};
    hdr.magic = DFG_MAGIC;
    hdr.version = DFG_PROTOCOL_VERSION;
    hdr.msg_type = static_cast<uint8_t>(type);
    hdr.flags = flags;
    hdr.payload_len = payload_len;
    return hdr;
}

bool validate_header(const MessageHeader& hdr) noexcept {
    return hdr.magic == DFG_MAGIC && hdr.version == DFG_PROTOCOL_VERSION;
}

std::array<uint8_t, RPC_HEADER_SIZE> encode_header(const MessageHeader& hdr) noexcept {
    std::array<uint8_t, RPC_HEADER_SIZE> out{};
    put_u32_be(out.data(), hdr.magic);
    out[4] = hdr.version;
    out[5] = hdr.msg_type;
    put_u16_be(out.data() + 6, hdr.flags);
    put_u64_be(out.data() + 8, hdr.payload_len);
    return out;
}

bool decode_header(const uint8_t* data, std::size_t len, MessageHeader& out) noexcept {
    if (data == nullptr || len < RPC_HEADER_SIZE) {
        return false;
    }
    out.magic = get_u32_be(data);
    out.version = data[4];
    out.msg_type = data[5];
    out.flags = get_u16_be(data + 6);
    out.payload_len = get_u64_be(data + 8);
    return true;
}

std::string msg_type_str(MsgType t) {
    switch (t) {
        case MsgType::PING: return "PING";
        case MsgType::PONG: return "PONG";
        case MsgType::REGISTER_UPLOAD: return "REGISTER_UPLOAD";
        case MsgType::REGISTER_UPLOAD_ACK: return "REGISTER_UPLOAD_ACK";
        case MsgType::GET_METADATA: return "GET_METADATA";
        case MsgType::METADATA_RESP: return "METADATA_RESP";
        case MsgType::REGISTER_MANIFEST_PART: return "REGISTER_MANIFEST_PART";
        case MsgType::REGISTER_MANIFEST_PART_ACK: return "REGISTER_MANIFEST_PART_ACK";
        case MsgType::FINALIZE_MANIFEST: return "FINALIZE_MANIFEST";
        case MsgType::FINALIZE_MANIFEST_ACK: return "FINALIZE_MANIFEST_ACK";
        case MsgType::GET_UPLOAD_STATUS: return "GET_UPLOAD_STATUS";
        case MsgType::UPLOAD_STATUS_RESP: return "UPLOAD_STATUS_RESP";
        case MsgType::COMPLETE_UPLOAD: return "COMPLETE_UPLOAD";
        case MsgType::COMPLETE_UPLOAD_ACK: return "COMPLETE_UPLOAD_ACK";
        case MsgType::LIST_FILES: return "LIST_FILES";
        case MsgType::LIST_FILES_RESP: return "LIST_FILES_RESP";
        case MsgType::REGISTER_NODE: return "REGISTER_NODE";
        case MsgType::REGISTER_NODE_ACK: return "REGISTER_NODE_ACK";
        case MsgType::UPLOAD_CHUNK: return "UPLOAD_CHUNK";
        case MsgType::UPLOAD_ACK: return "UPLOAD_ACK";
        case MsgType::CHUNK_REPLICATION: return "CHUNK_REPLICATION";
        case MsgType::CHUNK_ACCEPTED: return "CHUNK_ACCEPTED";
        case MsgType::DOWNLOAD_CHUNK: return "DOWNLOAD_CHUNK";
        case MsgType::DOWNLOAD_RESP: return "DOWNLOAD_RESP";
        case MsgType::CHUNK_ALREADY_PRESENT: return "CHUNK_ALREADY_PRESENT";
        case MsgType::REPAIR_CHUNK: return "REPAIR_CHUNK";
        case MsgType::DELETE_CHUNK: return "DELETE_CHUNK";
        case MsgType::DELETE_CHUNK_ACK: return "DELETE_CHUNK_ACK";
        case MsgType::DELETE_FILE: return "DELETE_FILE";
        case MsgType::DELETE_ACK: return "DELETE_ACK";
        case MsgType::FILE_ALREADY_EXISTS: return "FILE_ALREADY_EXISTS";
        case MsgType::SERVER_BUSY: return "SERVER_BUSY";
        case MsgType::METADATA_UNAVAILABLE: return "METADATA_UNAVAILABLE";
        case MsgType::ERROR_RESP: return "ERROR_RESP";
    }
    return "UNKNOWN(" + std::to_string(static_cast<int>(t)) + ")";
}

std::string msg_type_str(uint8_t t) {
    return msg_type_str(static_cast<MsgType>(t));
}

std::string content_state_str(ContentState s) {
    switch (s) {
        case ContentState::RegisteringManifest: return "REGISTERING_MANIFEST";
        case ContentState::ReadyForUpload: return "READY_FOR_UPLOAD";
        case ContentState::Uploading: return "UPLOADING";
        case ContentState::Verifying: return "VERIFYING";
        case ContentState::Committed: return "COMMITTED";
        case ContentState::VerificationFailed: return "VERIFICATION_FAILED";
        case ContentState::Expired: return "EXPIRED";
        case ContentState::GcEligible: return "GC_ELIGIBLE";
        case ContentState::Deleting: return "DELETING";
        case ContentState::Deleted: return "DELETED";
    }
    return "UNKNOWN(" + std::to_string(static_cast<int>(s)) + ")";
}

// --- ByteWriter / ByteReader ---

void ByteWriter::write_u8(uint8_t v) {
    buf_.push_back(v);
}

void ByteWriter::write_u16(uint16_t v) {
    uint8_t tmp[2];
    put_u16_be(tmp, v);
    write_bytes(tmp, sizeof(tmp));
}

void ByteWriter::write_u32(uint32_t v) {
    uint8_t tmp[4];
    put_u32_be(tmp, v);
    write_bytes(tmp, sizeof(tmp));
}

void ByteWriter::write_u64(uint64_t v) {
    uint8_t tmp[8];
    put_u64_be(tmp, v);
    write_bytes(tmp, sizeof(tmp));
}

void ByteWriter::write_bytes(const void* data, std::size_t len) {
    if (len == 0) return;
    const auto* ptr = static_cast<const uint8_t*>(data);
    buf_.insert(buf_.end(), ptr, ptr + len);
}

void ByteWriter::write_string(std::string_view str) {
    write_u32(static_cast<uint32_t>(str.size()));
    write_bytes(str.data(), str.size());
}

bool ByteReader::read_u8(uint8_t& out) noexcept {
    if (remaining() < 1) return false;
    out = data_[pos_++];
    return true;
}

bool ByteReader::read_u16(uint16_t& out) noexcept {
    if (remaining() < 2) return false;
    out = get_u16_be(data_ + pos_);
    pos_ += 2;
    return true;
}

bool ByteReader::read_u32(uint32_t& out) noexcept {
    if (remaining() < 4) return false;
    out = get_u32_be(data_ + pos_);
    pos_ += 4;
    return true;
}

bool ByteReader::read_u64(uint64_t& out) noexcept {
    if (remaining() < 8) return false;
    out = get_u64_be(data_ + pos_);
    pos_ += 8;
    return true;
}

bool ByteReader::read_bytes(void* dst, std::size_t len) noexcept {
    if (remaining() < len) return false;
    if (len > 0) {
        std::memcpy(dst, data_ + pos_, len);
        pos_ += len;
    }
    return true;
}

bool ByteReader::read_string(std::string& out, std::size_t max_len) {
    uint32_t len = 0;
    if (!read_u32(len)) return false;
    if (len > max_len || remaining() < len) return false;
    out.assign(reinterpret_cast<const char*>(data_ + pos_), len);
    pos_ += len;
    return true;
}

// --- Payload Codecs ---

std::vector<uint8_t> encode(const ErrorPayload& p) {
    ByteWriter w;
    w.write_u16(static_cast<uint16_t>(p.code));
    w.write_string(p.message);
    return w.take();
}

bool decode(const uint8_t* data, std::size_t len, ErrorPayload& out) {
    ByteReader r(data, len);
    uint16_t code = 0;
    if (!r.read_u16(code) || !r.read_string(out.message, MAX_ENCODED_STRING) || !r.at_end()) {
        return false;
    }
    out.code = static_cast<ErrorCode>(code);
    return true;
}

std::vector<uint8_t> encode(const RegisterNodeRequest& p) {
    ByteWriter w;
    w.write_string(p.node_id);
    w.write_string(p.host);
    w.write_u16(p.port);
    return w.take();
}

bool decode(const uint8_t* data, std::size_t len, RegisterNodeRequest& out) {
    ByteReader r(data, len);
    return r.read_string(out.node_id, 256) &&
           r.read_string(out.host, 256) &&
           r.read_u16(out.port) &&
           r.at_end();
}

std::vector<uint8_t> encode(const RegisterNodeResponse& p) {
    ByteWriter w;
    w.write_u8(p.accepted ? 1 : 0);
    w.write_string(p.node_id);
    return w.take();
}

bool decode(const uint8_t* data, std::size_t len, RegisterNodeResponse& out) {
    ByteReader r(data, len);
    uint8_t acc = 0;
    if (!r.read_u8(acc) || !r.read_string(out.node_id, 256) || !r.at_end()) {
        return false;
    }
    out.accepted = (acc != 0);
    return true;
}

std::vector<uint8_t> encode(const RegisterUploadRequest& p) {
    ByteWriter w;
    w.write_string(p.file_name);
    w.write_u64(p.file_size_bytes);
    w.write_array(p.file_hash);
    w.write_u64(p.chunk_count);
    w.write_u64(p.chunk_size_bytes);
    w.write_u8(static_cast<uint8_t>(p.file_hash_algo));
    w.write_u8(static_cast<uint8_t>(p.chunk_hash_algo));
    return w.take();
}

bool decode(const uint8_t* data, std::size_t len, RegisterUploadRequest& out) {
    ByteReader r(data, len);
    uint8_t fh_algo = 0;
    uint8_t ch_algo = 0;
    if (!r.read_string(out.file_name, 1024) ||
        !r.read_u64(out.file_size_bytes) ||
        !r.read_array(out.file_hash) ||
        !r.read_u64(out.chunk_count) ||
        !r.read_u64(out.chunk_size_bytes) ||
        !r.read_u8(fh_algo) ||
        !r.read_u8(ch_algo) ||
        !r.at_end()) {
        return false;
    }
    out.file_hash_algo = static_cast<HashAlgorithm>(fh_algo);
    out.chunk_hash_algo = static_cast<HashAlgorithm>(ch_algo);
    return true;
}

std::vector<uint8_t> encode(const RegisterUploadResponse& p) {
    ByteWriter w;
    w.write_u8(static_cast<uint8_t>(p.outcome));
    w.write_u8(static_cast<uint8_t>(p.state));
    w.write_array(p.file_hash);
    w.write_string(p.assigned_head_id);
    w.write_u64(p.chunk_size_bytes);
    w.write_u64(p.chunk_count);
    return w.take();
}

bool decode(const uint8_t* data, std::size_t len, RegisterUploadResponse& out) {
    ByteReader r(data, len);
    uint8_t outcome = 0;
    uint8_t state = 0;
    if (!r.read_u8(outcome) ||
        !r.read_u8(state) ||
        !r.read_array(out.file_hash) ||
        !r.read_string(out.assigned_head_id, 256) ||
        !r.read_u64(out.chunk_size_bytes) ||
        !r.read_u64(out.chunk_count) ||
        !r.at_end()) {
        return false;
    }
    out.outcome = static_cast<RegisterOutcome>(outcome);
    out.state = static_cast<ContentState>(state);
    return true;
}

std::vector<uint8_t> encode(const RegisterManifestPartRequest& p) {
    ByteWriter w;
    w.write_array(p.file_hash);
    w.write_u64(p.start_chunk_index);
    w.write_u32(static_cast<uint32_t>(p.chunk_hashes.size()));
    for (const auto& h : p.chunk_hashes) {
        w.write_array(h);
    }
    return w.take();
}

bool decode(const uint8_t* data, std::size_t len, RegisterManifestPartRequest& out) {
    ByteReader r(data, len);
    uint32_t count = 0;
    if (!r.read_array(out.file_hash) ||
        !r.read_u64(out.start_chunk_index) ||
        !r.read_u32(count) ||
        count > MAX_MANIFEST_PART_COUNT ||
        r.remaining() != static_cast<std::size_t>(count) * dfg::crypto::SHA256_DIGEST_LEN) {
        return false;
    }
    out.chunk_hashes.resize(count);
    for (uint32_t i = 0; i < count; ++i) {
        if (!r.read_array(out.chunk_hashes[i])) {
            return false;
        }
    }
    return r.at_end();
}

std::vector<uint8_t> encode(const RegisterManifestPartResponse& p) {
    ByteWriter w;
    w.write_array(p.file_hash);
    w.write_u64(p.registered_count);
    w.write_u64(p.total_chunk_count);
    return w.take();
}

bool decode(const uint8_t* data, std::size_t len, RegisterManifestPartResponse& out) {
    ByteReader r(data, len);
    return r.read_array(out.file_hash) &&
           r.read_u64(out.registered_count) &&
           r.read_u64(out.total_chunk_count) &&
           r.at_end();
}

std::vector<uint8_t> encode(const FinalizeManifestRequest& p) {
    ByteWriter w;
    w.write_array(p.file_hash);
    return w.take();
}

bool decode(const uint8_t* data, std::size_t len, FinalizeManifestRequest& out) {
    ByteReader r(data, len);
    return r.read_array(out.file_hash) && r.at_end();
}

std::vector<uint8_t> encode(const FinalizeManifestResponse& p) {
    ByteWriter w;
    w.write_array(p.file_hash);
    w.write_u8(static_cast<uint8_t>(p.state));
    w.write_u64(p.chunk_count);
    return w.take();
}

bool decode(const uint8_t* data, std::size_t len, FinalizeManifestResponse& out) {
    ByteReader r(data, len);
    uint8_t state = 0;
    if (!r.read_array(out.file_hash) ||
        !r.read_u8(state) ||
        !r.read_u64(out.chunk_count) ||
        !r.at_end()) {
        return false;
    }
    out.state = static_cast<ContentState>(state);
    return true;
}

std::array<uint8_t, UPLOAD_CHUNK_PREFIX_SIZE> encode_prefix(const UploadChunkPrefix& p) noexcept {
    std::array<uint8_t, UPLOAD_CHUNK_PREFIX_SIZE> out{};
    std::memcpy(out.data(), p.file_hash.data(), p.file_hash.size());
    put_u64_be(out.data() + 64, p.order_id);
    put_u64_be(out.data() + 72, p.file_size);
    put_u64_be(out.data() + 80, p.chunk_size);
    return out;
}

bool decode_prefix(const uint8_t* data, std::size_t len, UploadChunkPrefix& out) noexcept {
    if (data == nullptr || len < UPLOAD_CHUNK_PREFIX_SIZE) {
        return false;
    }
    std::memcpy(out.file_hash.data(), data, out.file_hash.size());
    out.order_id = get_u64_be(data + 64);
    out.file_size = get_u64_be(data + 72);
    out.chunk_size = get_u64_be(data + 80);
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
    return r.read_array(out.file_hash) &&
           r.read_u64(out.chunk_index) &&
           r.read_u32(out.accepted_replicas) &&
           r.at_end();
}

std::array<uint8_t, CHUNK_REPLICATION_PREFIX_SIZE> encode_prefix(const ChunkReplicationPrefix& p) noexcept {
    std::array<uint8_t, CHUNK_REPLICATION_PREFIX_SIZE> out{};
    std::memcpy(out.data(), p.file_hash.data(), p.file_hash.size());
    put_u64_be(out.data() + 64, p.order_id);
    std::memcpy(out.data() + 72, p.expected_sha256.data(), p.expected_sha256.size());
    put_u64_be(out.data() + 104, p.file_size);
    put_u64_be(out.data() + 112, p.chunk_size);
    return out;
}

bool decode_prefix(const uint8_t* data, std::size_t len, ChunkReplicationPrefix& out) noexcept {
    if (data == nullptr || len < CHUNK_REPLICATION_PREFIX_SIZE) {
        return false;
    }
    std::memcpy(out.file_hash.data(), data, out.file_hash.size());
    out.order_id = get_u64_be(data + 64);
    std::memcpy(out.expected_sha256.data(), data + 72, out.expected_sha256.size());
    out.file_size = get_u64_be(data + 104);
    out.chunk_size = get_u64_be(data + 112);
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
    return r.read_array(out.file_hash) &&
           r.read_u64(out.chunk_index) &&
           r.read_array(out.verified_sha256) &&
           r.at_end();
}

std::vector<uint8_t> encode(const DownloadChunkRequest& p) {
    ByteWriter w;
    w.write_array(p.file_hash);
    w.write_u64(p.chunk_index);
    return w.take();
}

bool decode(const uint8_t* data, std::size_t len, DownloadChunkRequest& out) {
    ByteReader r(data, len);
    return r.read_array(out.file_hash) &&
           r.read_u64(out.chunk_index) &&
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
    return r.read_array(out.file_hash) &&
           r.read_u64(out.chunk_index) &&
           r.read_array(out.expected_sha256) &&
           r.read_u64(out.expected_size) &&
           r.read_string(out.source_host, 256) &&
           r.read_u16(out.source_port) &&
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
    return r.read_array(out.file_hash) &&
           r.read_u64(out.chunk_index) &&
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
    if (!r.read_array(out.file_hash) ||
        !r.read_u8(state) ||
        !r.read_u64(out.chunk_count) ||
        !r.read_u64(out.accepted_count) ||
        !r.read_u32(mr_count) ||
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
    if (!r.read_array(out.file_hash) || !r.read_u8(state) || !r.at_end()) {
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
    ByteWriter w;
    w.write_string(p.file_name);
    w.write_array(p.file_hash);
    w.write_u64(p.file_size_bytes);
    w.write_u64(p.chunk_size_bytes);
    w.write_u32(static_cast<uint32_t>(p.chunks.size()));
    for (const auto& c : p.chunks) {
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
    if (!r.read_string(out.file_name, 1024) ||
        !r.read_array(out.file_hash) ||
        !r.read_u64(out.file_size_bytes) ||
        !r.read_u64(out.chunk_size_bytes) ||
        !r.read_u32(chunk_count) ||
        chunk_count > MAX_METADATA_CHUNKS) {
        return false;
    }
    out.chunks.resize(chunk_count);
    for (uint32_t i = 0; i < chunk_count; ++i) {
        auto& c = out.chunks[i];
        uint16_t rep_count = 0;
        if (!r.read_u64(c.chunk_index) ||
            !r.read_u64(c.expected_size) ||
            !r.read_array(c.expected_sha256) ||
            !r.read_u16(rep_count) ||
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
    return r.read_u32(out.limit) &&
           r.read_string(out.cursor, 1024) &&
           r.at_end();
}

std::vector<uint8_t> encode(const ListFilesResponse& p) {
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

// --- Framed I/O ---

bool send_frame(dfg::net::TcpStream& stream,
                MsgType type,
                const void* payload,
                std::size_t payload_len,
                int timeout_ms) {
    const auto hdr_bytes = encode_header(make_header(type, static_cast<uint64_t>(payload_len)));
    if (!stream.send_all(hdr_bytes.data(), hdr_bytes.size(), timeout_ms)) {
        return false;
    }
    if (payload_len == 0) {
        return true;
    }
    return stream.send_all(payload, payload_len, timeout_ms);
}

bool recv_frame(dfg::net::TcpStream& stream,
                MessageHeader& header_out,
                std::vector<uint8_t>& payload_out,
                uint64_t max_payload_len,
                int timeout_ms) {
    std::array<uint8_t, RPC_HEADER_SIZE> hdr_bytes{};
    if (!stream.recv_exact(hdr_bytes.data(), hdr_bytes.size(), timeout_ms)) {
        return false;
    }
    if (!decode_header(hdr_bytes.data(), hdr_bytes.size(), header_out) ||
        !validate_header(header_out) ||
        header_out.payload_len > max_payload_len) {
        return false;
    }
    payload_out.resize(static_cast<std::size_t>(header_out.payload_len));
    if (header_out.payload_len == 0) {
        return true;
    }
    return stream.recv_exact(payload_out.data(), payload_out.size(), timeout_ms);
}

} // namespace dfg::protocol
