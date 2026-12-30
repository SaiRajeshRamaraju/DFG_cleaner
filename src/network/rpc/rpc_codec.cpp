#include "network/rpc/rpc_codec.hpp"

#include <cstring>
#include <limits>
#include <stdexcept>

namespace dfg::protocol {
namespace {

// Returns true if v matches a defined HashAlgorithm enumerator.
bool is_valid_hash_algo(uint8_t v) noexcept {
    return v == static_cast<uint8_t>(HashAlgorithm::Sha256) ||
           v == static_cast<uint8_t>(HashAlgorithm::Sha512);
}

// Returns true if v is within the defined ContentState range.
bool is_valid_content_state(uint8_t v) noexcept {
    return v >= static_cast<uint8_t>(ContentState::RegisteringManifest) &&
           v <= static_cast<uint8_t>(ContentState::Deleted);
}

// Returns true if v is within the defined RegisterOutcome range.
bool is_valid_register_outcome(uint8_t v) noexcept {
    return v >= static_cast<uint8_t>(RegisterOutcome::Created) &&
           v <= static_cast<uint8_t>(RegisterOutcome::WaitingForContent);
}

// Returns true if v is within the defined ErrorCode range.
bool is_valid_error_code(uint16_t v) noexcept {
    return v <= static_cast<uint16_t>(ErrorCode::InternalError);
}

// Writes a 16-bit integer to dst[0..2) in big-endian order.
void put_u16_be(uint8_t* dst, uint16_t v) noexcept {
    dst[0] = static_cast<uint8_t>((v >> 8) & 0xFF);
    dst[1] = static_cast<uint8_t>(v & 0xFF);
}

// Writes a 32-bit integer to dst[0..4) in big-endian order.
void put_u32_be(uint8_t* dst, uint32_t v) noexcept {
    dst[0] = static_cast<uint8_t>((v >> 24) & 0xFF);
    dst[1] = static_cast<uint8_t>((v >> 16) & 0xFF);
    dst[2] = static_cast<uint8_t>((v >> 8) & 0xFF);
    dst[3] = static_cast<uint8_t>(v & 0xFF);
}

// Reads a 16-bit big-endian integer from src[0..2).
uint16_t get_u16_be(const uint8_t* src) noexcept {
    return static_cast<uint16_t>((static_cast<uint16_t>(src[0]) << 8) |
                                 static_cast<uint16_t>(src[1]));
}

// Reads a 32-bit big-endian integer from src[0..4).
uint32_t get_u32_be(const uint8_t* src) noexcept {
    return (static_cast<uint32_t>(src[0]) << 24) |
           (static_cast<uint32_t>(src[1]) << 16) |
           (static_cast<uint32_t>(src[2]) << 8) | static_cast<uint32_t>(src[3]);
}

constexpr std::size_t MAX_ENCODED_STRING = 4096;
constexpr std::size_t MAX_MANIFEST_PART_COUNT = 65536;

} // namespace

namespace detail {

void put_u64_be(uint8_t* dst, uint64_t v) noexcept {
    for (int i = 0; i < 8; ++i)
        dst[i] = static_cast<uint8_t>((v >> (56 - 8 * i)) & 0xFF);
}

uint64_t get_u64_be(const uint8_t* src) noexcept {
    uint64_t v = 0;
    for (int i = 0; i < 8; ++i)
        v = (v << 8) | static_cast<uint64_t>(src[i]);
    return v;
}

} // namespace detail

MessageHeader make_header(MsgType type, uint64_t payload_len,
                          uint16_t flags) noexcept {
    return MessageHeader{DFG_MAGIC, DFG_PROTOCOL_VERSION,
                         static_cast<uint8_t>(type), flags, payload_len};
}

bool validate_header(const MessageHeader& hdr) noexcept {
    return hdr.magic == DFG_MAGIC && hdr.version == DFG_PROTOCOL_VERSION &&
           hdr.flags == 0;
}

std::array<uint8_t, RPC_HEADER_SIZE>
encode_header(const MessageHeader& hdr) noexcept {
    std::array<uint8_t, RPC_HEADER_SIZE> out{};
    put_u32_be(out.data(), hdr.magic);
    out[4] = hdr.version;
    out[5] = hdr.msg_type;
    put_u16_be(out.data() + 6, hdr.flags);
    detail::put_u64_be(out.data() + 8, hdr.payload_len);
    return out;
}

bool decode_header(const uint8_t* data, std::size_t len,
                   MessageHeader& out) noexcept {
    if (data == nullptr || len < RPC_HEADER_SIZE)
        return false;
    out.magic = get_u32_be(data);
    out.version = data[4];
    out.msg_type = data[5];
    out.flags = get_u16_be(data + 6);
    out.payload_len = detail::get_u64_be(data + 8);
    return true;
}

std::string msg_type_str(MsgType t) {
    switch (t) {
    case MsgType::PING:
        return "PING";
    case MsgType::PONG:
        return "PONG";
    case MsgType::GET_SERVER_CONFIG:
        return "GET_SERVER_CONFIG";
    case MsgType::SERVER_CONFIG_RESP:
        return "SERVER_CONFIG_RESP";
    case MsgType::HEARTBEAT:
        return "HEARTBEAT";
    case MsgType::HEARTBEAT_ACK:
        return "HEARTBEAT_ACK";
    case MsgType::REGISTER_UPLOAD:
        return "REGISTER_UPLOAD";
    case MsgType::REGISTER_UPLOAD_ACK:
        return "REGISTER_UPLOAD_ACK";
    case MsgType::GET_METADATA:
        return "GET_METADATA";
    case MsgType::METADATA_RESP:
        return "METADATA_RESP";
    case MsgType::REGISTER_MANIFEST_PART:
        return "REGISTER_MANIFEST_PART";
    case MsgType::REGISTER_MANIFEST_PART_ACK:
        return "REGISTER_MANIFEST_PART_ACK";
    case MsgType::FINALIZE_MANIFEST:
        return "FINALIZE_MANIFEST";
    case MsgType::FINALIZE_MANIFEST_ACK:
        return "FINALIZE_MANIFEST_ACK";
    case MsgType::GET_UPLOAD_STATUS:
        return "GET_UPLOAD_STATUS";
    case MsgType::UPLOAD_STATUS_RESP:
        return "UPLOAD_STATUS_RESP";
    case MsgType::COMPLETE_UPLOAD:
        return "COMPLETE_UPLOAD";
    case MsgType::COMPLETE_UPLOAD_ACK:
        return "COMPLETE_UPLOAD_ACK";
    case MsgType::LIST_FILES:
        return "LIST_FILES";
    case MsgType::LIST_FILES_RESP:
        return "LIST_FILES_RESP";
    case MsgType::REGISTER_NODE:
        return "REGISTER_NODE";
    case MsgType::REGISTER_NODE_ACK:
        return "REGISTER_NODE_ACK";
    case MsgType::UPLOAD_CHUNK:
        return "UPLOAD_CHUNK";
    case MsgType::UPLOAD_ACK:
        return "UPLOAD_ACK";
    case MsgType::CHUNK_REPLICATION:
        return "CHUNK_REPLICATION";
    case MsgType::CHUNK_ACCEPTED:
        return "CHUNK_ACCEPTED";
    case MsgType::DOWNLOAD_CHUNK:
        return "DOWNLOAD_CHUNK";
    case MsgType::DOWNLOAD_RESP:
        return "DOWNLOAD_RESP";
    case MsgType::CHUNK_ALREADY_PRESENT:
        return "CHUNK_ALREADY_PRESENT";
    case MsgType::REPAIR_CHUNK:
        return "REPAIR_CHUNK";
    case MsgType::DELETE_CHUNK:
        return "DELETE_CHUNK";
    case MsgType::DELETE_CHUNK_ACK:
        return "DELETE_CHUNK_ACK";
    case MsgType::DELETE_FILE:
        return "DELETE_FILE";
    case MsgType::DELETE_ACK:
        return "DELETE_ACK";
    case MsgType::FILE_ALREADY_EXISTS:
        return "FILE_ALREADY_EXISTS";
    case MsgType::SERVER_BUSY:
        return "SERVER_BUSY";
    case MsgType::METADATA_UNAVAILABLE:
        return "METADATA_UNAVAILABLE";
    case MsgType::ERROR_RESP:
        return "ERROR_RESP";
    }
    return "UNKNOWN(" + std::to_string(static_cast<int>(t)) + ")";
}

std::string msg_type_str(uint8_t t) {
    return msg_type_str(static_cast<MsgType>(t));
}

std::string content_state_str(ContentState s) {
    switch (s) {
    case ContentState::RegisteringManifest:
        return "REGISTERING_MANIFEST";
    case ContentState::ReadyForUpload:
        return "READY_FOR_UPLOAD";
    case ContentState::Uploading:
        return "UPLOADING";
    case ContentState::Verifying:
        return "VERIFYING";
    case ContentState::Committed:
        return "COMMITTED";
    case ContentState::VerificationFailed:
        return "VERIFICATION_FAILED";
    case ContentState::Expired:
        return "EXPIRED";
    case ContentState::GcEligible:
        return "GC_ELIGIBLE";
    case ContentState::Deleting:
        return "DELETING";
    case ContentState::Deleted:
        return "DELETED";
    }
    return "UNKNOWN(" + std::to_string(static_cast<int>(s)) + ")";
}

void ByteWriter::write_u8(uint8_t v) {
    buf_.push_back(v);
}

void ByteWriter::write_u16(uint16_t v) {
    uint8_t b[2];
    put_u16_be(b, v);
    write_bytes(b, 2);
}

void ByteWriter::write_u32(uint32_t v) {
    uint8_t b[4];
    put_u32_be(b, v);
    write_bytes(b, 4);
}

void ByteWriter::write_u64(uint64_t v) {
    uint8_t b[8];
    detail::put_u64_be(b, v);
    write_bytes(b, 8);
}
void ByteWriter::write_bytes(const void* data, std::size_t len) {
    if (len == 0)
        return;
    const auto* ptr = static_cast<const uint8_t*>(data);
    buf_.insert(buf_.end(), ptr, ptr + len);
}
void ByteWriter::write_string(std::string_view str) {
    if (str.size() > std::numeric_limits<uint32_t>::max()) {
        throw std::length_error("string exceeds uint32 length prefix");
    }
    write_u32(static_cast<uint32_t>(str.size()));
    write_bytes(str.data(), str.size());
}

bool ByteReader::read_u8(uint8_t& out) noexcept {
    if (remaining() < 1)
        return false;
    out = data_[pos_++];
    return true;
}
bool ByteReader::read_u16(uint16_t& out) noexcept {
    if (remaining() < 2)
        return false;
    out = get_u16_be(data_ + pos_);
    pos_ += 2;
    return true;
}
bool ByteReader::read_u32(uint32_t& out) noexcept {
    if (remaining() < 4)
        return false;
    out = get_u32_be(data_ + pos_);
    pos_ += 4;
    return true;
}
bool ByteReader::read_u64(uint64_t& out) noexcept {
    if (remaining() < 8)
        return false;
    out = detail::get_u64_be(data_ + pos_);
    pos_ += 8;
    return true;
}
bool ByteReader::read_bytes(void* dst, std::size_t len) noexcept {
    if (remaining() < len)
        return false;
    if (len > 0) {
        std::memcpy(dst, data_ + pos_, len);
        pos_ += len;
    }
    return true;
}
bool ByteReader::read_string(std::string& out, std::size_t max_len) {
    uint32_t len = 0;
    if (!read_u32(len) || len > max_len || remaining() < len)
        return false;
    out.assign(reinterpret_cast<const char*>(data_ + pos_), len);
    pos_ += len;
    return true;
}

std::vector<uint8_t> encode(const ErrorPayload& p) {
    ByteWriter w;
    w.write_u16(static_cast<uint16_t>(p.code));
    w.write_string(p.message);
    return w.take();
}

bool decode(const uint8_t* data, std::size_t len, ErrorPayload& out) {
    ByteReader r(data, len);
    uint16_t code = 0;
    if (!r.read_u16(code) || !is_valid_error_code(code) ||
        !r.read_string(out.message, MAX_ENCODED_STRING) || !r.at_end()) {
        return false;
    }
    out.code = static_cast<ErrorCode>(code);
    return true;
}

std::vector<uint8_t> encode(const GetServerConfigRequest& p) {
    ByteWriter w;
    w.write_u64(p.file_size_bytes);
    return w.take();
}

bool decode(const uint8_t* data, std::size_t len, GetServerConfigRequest& out) {
    ByteReader r(data, len);
    return r.read_u64(out.file_size_bytes) && r.at_end();
}

std::vector<uint8_t> encode(const ServerConfigResponse& p) {
    ByteWriter w;
    w.write_u64(p.chunk_size_bytes);
    w.write_u32(p.max_manifest_batch_size);
    w.write_u32(p.max_parallel_connections);
    w.write_u64(p.max_chunk_size_bytes);
    return w.take();
}

bool decode(const uint8_t* data, std::size_t len, ServerConfigResponse& out) {
    ByteReader r(data, len);
    return r.read_u64(out.chunk_size_bytes) &&
           r.read_u32(out.max_manifest_batch_size) &&
           r.read_u32(out.max_parallel_connections) &&
           r.read_u64(out.max_chunk_size_bytes) && r.at_end();
}

std::vector<uint8_t> encode(const HeartbeatRequest& p) {
    ByteWriter w;
    w.write_string(p.node_id);
    return w.take();
}

bool decode(const uint8_t* data, std::size_t len, HeartbeatRequest& out) {
    ByteReader r(data, len);
    return r.read_string(out.node_id, 256) && r.at_end();
}

std::vector<uint8_t> encode(const HeartbeatResponse& p) {
    ByteWriter w;
    w.write_u8(p.registered ? 1 : 0);
    w.write_u32(p.next_interval_ms);
    return w.take();
}

bool decode(const uint8_t* data, std::size_t len, HeartbeatResponse& out) {
    ByteReader r(data, len);
    uint8_t reg = 0;
    if (!r.read_u8(reg) || !r.read_u32(out.next_interval_ms) || !r.at_end()) {
        return false;
    }
    out.registered = (reg != 0);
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
    return r.read_string(out.node_id, 256) && r.read_string(out.host, 256) &&
           r.read_u16(out.port) && r.at_end();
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
    uint8_t fh = 0;
    uint8_t ch = 0;
    if (!r.read_string(out.file_name, 1024) ||
        !r.read_u64(out.file_size_bytes) || !r.read_array(out.file_hash) ||
        !r.read_u64(out.chunk_count) || !r.read_u64(out.chunk_size_bytes) ||
        !r.read_u8(fh) || !is_valid_hash_algo(fh) || !r.read_u8(ch) ||
        !is_valid_hash_algo(ch) || !r.at_end()) {
        return false;
    }
    out.file_hash_algo = static_cast<HashAlgorithm>(fh);
    out.chunk_hash_algo = static_cast<HashAlgorithm>(ch);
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
    if (!r.read_u8(outcome) || !is_valid_register_outcome(outcome) ||
        !r.read_u8(state) || !is_valid_content_state(state) ||
        !r.read_array(out.file_hash) ||
        !r.read_string(out.assigned_head_id, 256) ||
        !r.read_u64(out.chunk_size_bytes) || !r.read_u64(out.chunk_count) ||
        !r.at_end()) {
        return false;
    }
    out.outcome = static_cast<RegisterOutcome>(outcome);
    out.state = static_cast<ContentState>(state);
    return true;
}

std::vector<uint8_t> encode(const RegisterManifestPartRequest& p) {
    if (p.chunk_hashes.size() > std::numeric_limits<uint32_t>::max()) {
        throw std::length_error("manifest batch exceeds uint32 count");
    }
    ByteWriter w;
    w.write_array(p.file_hash);
    w.write_u64(p.start_chunk_index);
    w.write_u32(static_cast<uint32_t>(p.chunk_hashes.size()));
    for (const auto& h : p.chunk_hashes) {
        w.write_array(h);
    }
    return w.take();
}

bool decode(const uint8_t* data, std::size_t len,
            RegisterManifestPartRequest& out) {
    ByteReader r(data, len);
    uint32_t count = 0;
    if (!r.read_array(out.file_hash) || !r.read_u64(out.start_chunk_index) ||
        !r.read_u32(count) || count > MAX_MANIFEST_PART_COUNT ||
        r.remaining() !=
            static_cast<std::size_t>(count) * dfg::crypto::SHA256_DIGEST_LEN) {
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

bool decode(const uint8_t* data, std::size_t len,
            RegisterManifestPartResponse& out) {
    ByteReader r(data, len);
    return r.read_array(out.file_hash) && r.read_u64(out.registered_count) &&
           r.read_u64(out.total_chunk_count) && r.at_end();
}

std::vector<uint8_t> encode(const FinalizeManifestRequest& p) {
    ByteWriter w;
    w.write_array(p.file_hash);
    return w.take();
}

bool decode(const uint8_t* data, std::size_t len,
            FinalizeManifestRequest& out) {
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

bool decode(const uint8_t* data, std::size_t len,
            FinalizeManifestResponse& out) {
    ByteReader r(data, len);
    uint8_t state = 0;
    if (!r.read_array(out.file_hash) || !r.read_u8(state) ||
        !is_valid_content_state(state) || !r.read_u64(out.chunk_count) ||
        !r.at_end()) {
        return false;
    }
    out.state = static_cast<ContentState>(state);
    return true;
}

} // namespace dfg::protocol
