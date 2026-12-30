#include "server/chunk_server/handlers/chunk_rpc_handlers.hpp"

#include "network/rpc/rpc_codec.hpp"
#include "network/rpc/rpc_frame.hpp"
#include "network/transport/zero_copy.hpp"

#include <algorithm>
#include <array>
#include <limits>

namespace dfg::cluster_server {
namespace {

using namespace dfg::protocol;

constexpr std::size_t kStreamBufSize = 65536;

// Result of draining a fixed-length stream into an optional write session.
enum class StreamWriteStatus {
    Ok,
    StreamError,
    WriterError
};

// Reads exactly total_len bytes from stream, continuing to drain even if
// writer is null or fails to append. Returns StreamError on recv failure,
// WriterError if writer is null or append() fails, else Ok.
StreamWriteStatus
stream_exact_to_writer(dfg::net::TcpStream& stream, uint64_t total_len,
                       dfg::storage::IChunkWriteSession* writer,
                       int timeout_ms) {
    uint8_t buf[kStreamBufSize];
    uint64_t remaining = total_len;
    bool writer_ok = (writer != nullptr);

    while (remaining > 0) {
        const std::size_t want = static_cast<std::size_t>(
            std::min<uint64_t>(remaining, sizeof(buf)));
        if (!stream.recv_exact(buf, want, timeout_ms))
            return StreamWriteStatus::StreamError;
        if (writer_ok && !writer->append(buf, want))
            writer_ok = false;
        remaining -= want;
    }
    return writer_ok ? StreamWriteStatus::Ok : StreamWriteStatus::WriterError;
}

// Maps outcome to CHUNK_ACCEPTED, CHUNK_ALREADY_PRESENT, or ERROR_RESP.
// Returns false if sending fails or outcome.status is unknown.
bool send_chunk_write_response(dfg::net::TcpStream& stream,
                               const Sha512Digest& file_hash,
                               uint64_t chunk_index,
                               const dfg::storage::ChunkWriteOutcome& outcome,
                               int timeout_ms) {
    switch (outcome.status) {
    case dfg::storage::ChunkWriteStatus::Accepted:
        return send_frame(stream, MsgType::CHUNK_ACCEPTED,
                          encode(ChunkAckPayload{file_hash, chunk_index,
                                                 outcome.verified_sha256}),
                          timeout_ms);
    case dfg::storage::ChunkWriteStatus::AlreadyPresent:
        return send_frame(stream, MsgType::CHUNK_ALREADY_PRESENT,
                          encode(ChunkAckPayload{file_hash, chunk_index,
                                                 outcome.verified_sha256}),
                          timeout_ms);
    case dfg::storage::ChunkWriteStatus::SizeMismatch:
        return send_chunk_error(stream, ErrorCode::SizeMismatch,
                                outcome.error_message, timeout_ms);
    case dfg::storage::ChunkWriteStatus::ChecksumMismatch:
        return send_chunk_error(stream, ErrorCode::ChecksumMismatch,
                                outcome.error_message, timeout_ms);
    case dfg::storage::ChunkWriteStatus::Conflict:
        return send_chunk_error(stream, ErrorCode::Conflict,
                                outcome.error_message, timeout_ms);
    case dfg::storage::ChunkWriteStatus::IoError:
        return send_chunk_error(stream, ErrorCode::StorageError,
                                outcome.error_message, timeout_ms);
    }
    return false;
}

} // namespace

bool send_chunk_error(dfg::net::TcpStream& stream, ErrorCode code,
                      const std::string& msg, int timeout_ms) {
    return send_frame(stream, MsgType::ERROR_RESP,
                      encode(ErrorPayload{code, msg}), timeout_ms);
}

bool handle_chunk_replication(dfg::net::TcpStream& stream,
                              const MessageHeader& hdr,
                              dfg::storage::IChunkStore& store,
                              uint64_t max_chunk_size, int timeout_ms) {
    if (hdr.payload_len < CHUNK_REPLICATION_PREFIX_SIZE) {
        send_chunk_error(stream, ErrorCode::InvalidFrame,
                         "CHUNK_REPLICATION payload too short", 2000);
        return false;
    }

    std::array<uint8_t, CHUNK_REPLICATION_PREFIX_SIZE> prefix_buf{};
    if (!stream.recv_exact(prefix_buf.data(), prefix_buf.size(), timeout_ms))
        return false;

    ChunkReplicationPrefix prefix{};
    if (!decode_prefix(prefix_buf.data(), prefix_buf.size(), prefix)) {
        send_chunk_error(stream, ErrorCode::InvalidFrame,
                         "failed to decode CHUNK_REPLICATION prefix", 2000);
        return false;
    }

    if (prefix.chunk_size == 0 || prefix.file_size == 0 ||
        prefix.chunk_size > max_chunk_size ||
        prefix.chunk_size > prefix.file_size ||
        prefix.chunk_size > std::numeric_limits<uint64_t>::max() -
                                CHUNK_REPLICATION_PREFIX_SIZE ||
        hdr.payload_len != CHUNK_REPLICATION_PREFIX_SIZE + prefix.chunk_size) {
        send_chunk_error(stream, ErrorCode::SizeMismatch,
                         "declared chunk/file size mismatch or exceeds limit",
                         2000);
        return false;
    }

    auto writer = store.begin_write(prefix.file_hash, prefix.order_id,
                                    prefix.expected_sha256, prefix.chunk_size);
    if (!writer) {
        (void)stream_exact_to_writer(stream, prefix.chunk_size, nullptr,
                                     timeout_ms);
        return send_chunk_error(stream, ErrorCode::StorageError,
                                "failed to open temp chunk file", timeout_ms);
    }

    const auto stream_res = stream_exact_to_writer(stream, prefix.chunk_size,
                                                   writer.get(), timeout_ms);
    if (stream_res != StreamWriteStatus::Ok) {
        writer->abort();
        if (stream_res == StreamWriteStatus::WriterError) {
            return send_chunk_error(stream, ErrorCode::StorageError,
                                    "failed writing chunk to temporary storage",
                                    timeout_ms);
        }
        return false;
    }

    return send_chunk_write_response(stream, prefix.file_hash, prefix.order_id,
                                     writer->commit(), timeout_ms);
}

bool handle_download_chunk(dfg::net::TcpStream& stream,
                           const std::vector<uint8_t>& payload,
                           dfg::storage::IChunkStore& store, int timeout_ms) {
    DownloadChunkRequest req;
    if (!decode(payload.data(), payload.size(), req)) {
        return send_chunk_error(stream, ErrorCode::InvalidFrame,
                                "invalid DOWNLOAD_CHUNK payload", timeout_ms);
    }

    auto handle = store.open_read(req.file_hash, req.chunk_index);
    if (!handle.has_value()) {
        return send_chunk_error(stream, ErrorCode::NotFound, "chunk not found",
                                timeout_ms);
    }

    ByteWriter prefix_w;
    prefix_w.write_u64(handle->size());
    const auto prefix = prefix_w.take();
    const auto hdr_bytes = encode_header(
        make_header(MsgType::DOWNLOAD_RESP,
                    static_cast<uint64_t>(prefix.size()) + handle->size()));
    if (!stream.send_all(hdr_bytes.data(), hdr_bytes.size(), timeout_ms) ||
        !stream.send_all(prefix.data(), prefix.size(), timeout_ms)) {
        return false;
    }
    return dfg::net::sendfile_all(stream.fd(), handle->fd(), 0, handle->size(),
                                  timeout_ms);
}

bool handle_repair_chunk(dfg::net::TcpStream& stream,
                         const std::vector<uint8_t>& payload,
                         dfg::storage::IChunkStore& store,
                         uint64_t max_chunk_size, int timeout_ms) {
    RepairChunkRequest req;
    if (!decode(payload.data(), payload.size(), req)) {
        return send_chunk_error(stream, ErrorCode::InvalidFrame,
                                "invalid REPAIR_CHUNK payload", timeout_ms);
    }
    if (req.expected_size == 0 || req.expected_size > max_chunk_size ||
        req.expected_size >
            std::numeric_limits<uint64_t>::max() - DOWNLOAD_RESP_PREFIX_SIZE) {
        return send_chunk_error(stream, ErrorCode::SizeMismatch,
                                "repair chunk size invalid or exceeds limit",
                                timeout_ms);
    }
    if (req.source_host.empty() || req.source_port == 0) {
        return send_chunk_error(stream, ErrorCode::InvalidMetadata,
                                "repair source endpoint is invalid",
                                timeout_ms);
    }

    try {
        const int connect_timeout_ms =
            (timeout_ms > 0) ? std::min(timeout_ms, 5000) : 5000;
        dfg::net::TcpStream source = dfg::net::TcpConnector::connect(
            req.source_host, req.source_port, connect_timeout_ms);
        if (!send_frame(
                source, MsgType::DOWNLOAD_CHUNK,
                encode(DownloadChunkRequest{req.file_hash, req.chunk_index}),
                timeout_ms)) {
            return send_chunk_error(stream, ErrorCode::ReplicaFailure,
                                    "failed to request source chunk",
                                    timeout_ms);
        }

        std::array<uint8_t, RPC_HEADER_SIZE> hdr_bytes{};
        if (!source.recv_exact(hdr_bytes.data(), hdr_bytes.size(),
                               timeout_ms)) {
            return send_chunk_error(stream, ErrorCode::ReplicaFailure,
                                    "failed to read source response header",
                                    timeout_ms);
        }
        MessageHeader resp_hdr{};
        if (!decode_header(hdr_bytes.data(), hdr_bytes.size(), resp_hdr) ||
            !validate_header(resp_hdr) ||
            static_cast<MsgType>(resp_hdr.msg_type) != MsgType::DOWNLOAD_RESP ||
            resp_hdr.payload_len !=
                DOWNLOAD_RESP_PREFIX_SIZE + req.expected_size) {
            return send_chunk_error(
                stream, ErrorCode::ReplicaFailure,
                "unexpected or invalid source chunk response", timeout_ms);
        }

        std::array<uint8_t, DOWNLOAD_RESP_PREFIX_SIZE> len_buf{};
        if (!source.recv_exact(len_buf.data(), len_buf.size(), timeout_ms)) {
            return send_chunk_error(stream, ErrorCode::ReplicaFailure,
                                    "failed to read source chunk length",
                                    timeout_ms);
        }
        uint64_t chunk_len = 0;
        ByteReader len_r(len_buf.data(), len_buf.size());
        if (!len_r.read_u64(chunk_len) || chunk_len != req.expected_size) {
            return send_chunk_error(stream, ErrorCode::SizeMismatch,
                                    "source chunk length mismatch", timeout_ms);
        }

        auto writer =
            store.begin_write(req.file_hash, req.chunk_index,
                              req.expected_sha256, req.expected_size,
                              /*quarantine_corrupt_on_conflict=*/true);
        if (!writer) {
            return send_chunk_error(stream, ErrorCode::StorageError,
                                    "failed to create temp file for repair",
                                    timeout_ms);
        }
        if (stream_exact_to_writer(source, req.expected_size, writer.get(),
                                   timeout_ms) != StreamWriteStatus::Ok) {
            writer->abort();
            return send_chunk_error(stream, ErrorCode::ReplicaFailure,
                                    "failed streaming repair chunk from source",
                                    timeout_ms);
        }
        return send_chunk_write_response(stream, req.file_hash, req.chunk_index,
                                         writer->commit(), timeout_ms);
    } catch (const std::exception& e) {
        return send_chunk_error(stream, ErrorCode::ReplicaFailure, e.what(),
                                timeout_ms);
    }
}

bool handle_delete_chunk(dfg::net::TcpStream& stream,
                         const std::vector<uint8_t>& payload,
                         dfg::storage::IChunkStore& store, int timeout_ms) {
    DeleteChunkRequest req;
    if (!decode(payload.data(), payload.size(), req)) {
        return send_chunk_error(stream, ErrorCode::InvalidFrame,
                                "invalid DELETE_CHUNK payload", timeout_ms);
    }
    if (!store.remove(req.file_hash, req.chunk_index)) {
        return send_chunk_error(stream, ErrorCode::StorageError,
                                "failed to delete chunk", timeout_ms);
    }
    return send_frame(stream, MsgType::DELETE_CHUNK_ACK, nullptr, 0,
                      timeout_ms);
}

} // namespace dfg::cluster_server
