#include "client/transfer/chunk_transfer.hpp"

#include "network/rpc/rpc_codec.hpp"
#include "network/rpc/rpc_frame.hpp"

#include <algorithm>
#include <array>
#include <cerrno>
#include <cstring>
#include <fcntl.h>
#include <limits>
#include <unistd.h>

namespace dfg::client {
namespace {

using namespace dfg::protocol;
constexpr std::size_t kIoBufSize = 65536;

} // namespace

std::string format_error_payload(const std::vector<uint8_t>& payload) {
    ErrorPayload err;
    return decode(payload.data(), payload.size(), err)
               ? err.message
               : "unparseable error response";
}

bool upload_single_chunk(dfg::net::TcpStream& stream,
                         const std::string& local_path,
                         const Sha512Digest& file_hash, uint64_t order_id,
                         uint64_t file_size, uint64_t offset,
                         uint64_t chunk_size, int timeout_ms,
                         std::string& error_out) {
    if (offset > static_cast<uint64_t>(std::numeric_limits<off_t>::max()) ||
        chunk_size >
            std::numeric_limits<uint64_t>::max() - UPLOAD_CHUNK_PREFIX_SIZE) {
        error_out = "chunk offset or size out of range";
        return false;
    }

    const int fd = ::open(local_path.c_str(), O_RDONLY | O_CLOEXEC);
    if (fd < 0) {
        error_out = "cannot open file for chunk upload";
        return false;
    }
    if (::lseek(fd, static_cast<off_t>(offset), SEEK_SET) < 0) {
        ::close(fd);
        error_out = "lseek failed for chunk " + std::to_string(order_id);
        return false;
    }

    const auto prefix_bytes = encode_prefix(
        UploadChunkPrefix{file_hash, order_id, file_size, chunk_size});
    const auto hdr_bytes = encode_header(make_header(
        MsgType::UPLOAD_CHUNK, UPLOAD_CHUNK_PREFIX_SIZE + chunk_size));
    if (!stream.send_all(hdr_bytes.data(), hdr_bytes.size(), timeout_ms) ||
        !stream.send_all(prefix_bytes.data(), prefix_bytes.size(),
                         timeout_ms)) {
        ::close(fd);
        error_out = "failed sending UPLOAD_CHUNK header";
        return false;
    }

    uint8_t buf[kIoBufSize];
    uint64_t remaining = chunk_size;
    while (remaining > 0) {
        const std::size_t want = static_cast<std::size_t>(
            std::min<uint64_t>(remaining, sizeof(buf)));
        const ssize_t n = ::read(fd, buf, want);
        if (n > 0) {
            if (!stream.send_all(buf, static_cast<std::size_t>(n),
                                 timeout_ms)) {
                ::close(fd);
                error_out = "failed streaming chunk bytes to head server";
                return false;
            }
            remaining -= static_cast<uint64_t>(n);
            continue;
        }
        if (n < 0 && errno == EINTR)
            continue;
        ::close(fd);
        error_out = "unexpected EOF reading local file chunk";
        return false;
    }
    ::close(fd);

    MessageHeader resp_hdr{};
    std::vector<uint8_t> resp_payload;
    if (!recv_frame(stream, resp_hdr, resp_payload, MAX_CONTROL_PAYLOAD_LEN,
                    timeout_ms)) {
        error_out = "failed reading UPLOAD_ACK response";
        return false;
    }
    if (static_cast<MsgType>(resp_hdr.msg_type) != MsgType::UPLOAD_ACK) {
        error_out = format_error_payload(resp_payload);
        return false;
    }

    UploadAckResponse ack;
    if (!decode(resp_payload.data(), resp_payload.size(), ack) ||
        ack.file_hash != file_hash || ack.chunk_index != order_id) {
        error_out = "mismatched UPLOAD_ACK metadata";
        return false;
    }
    return true;
}

bool download_chunk_from_replica(const NodeEndpoint& replica,
                                 const Sha512Digest& file_hash,
                                 const ChunkLocationInfo& chunk, int out_fd,
                                 dfg::crypto::IncrementalHasher& file_sha512,
                                 int timeout_ms, std::string& error_out) {
    if (chunk.expected_size >
        std::numeric_limits<uint64_t>::max() - DOWNLOAD_RESP_PREFIX_SIZE) {
        error_out = "expected chunk size overflows frame length";
        return false;
    }

    try {
        const int connect_timeout_ms =
            (timeout_ms > 0) ? std::min(timeout_ms, 5000) : 5000;
        dfg::net::TcpStream conn = dfg::net::TcpConnector::connect(
            replica.host, replica.port, connect_timeout_ms);
        if (!send_frame(
                conn, MsgType::DOWNLOAD_CHUNK,
                encode(DownloadChunkRequest{file_hash, chunk.chunk_index}),
                timeout_ms)) {
            error_out = "failed sending DOWNLOAD_CHUNK";
            return false;
        }
        std::array<uint8_t, RPC_HEADER_SIZE> hdr_bytes{};
        if (!conn.recv_exact(hdr_bytes.data(), hdr_bytes.size(), timeout_ms)) {
            error_out = "failed receiving DOWNLOAD_RESP header";
            return false;
        }
        MessageHeader hdr{};
        if (!decode_header(hdr_bytes.data(), hdr_bytes.size(), hdr) ||
            !validate_header(hdr) ||
            static_cast<MsgType>(hdr.msg_type) != MsgType::DOWNLOAD_RESP ||
            hdr.payload_len !=
                DOWNLOAD_RESP_PREFIX_SIZE + chunk.expected_size) {
            error_out = "invalid DOWNLOAD_RESP header";
            return false;
        }
        std::array<uint8_t, DOWNLOAD_RESP_PREFIX_SIZE> len_buf{};
        if (!conn.recv_exact(len_buf.data(), len_buf.size(), timeout_ms)) {
            error_out = "failed reading chunk length prefix";
            return false;
        }
        ByteReader len_r(len_buf.data(), len_buf.size());
        uint64_t chunk_len = 0;
        if (!len_r.read_u64(chunk_len) || chunk_len != chunk.expected_size) {
            error_out = "downloaded chunk size mismatch";
            return false;
        }

        dfg::crypto::IncrementalHasher chunk_sha256(
            dfg::crypto::HashAlgorithm::Sha256);
        // Hash into a cloned context so a failed/corrupted replica retry never
        // pollutes the caller's whole-file SHA-512 state.
        dfg::crypto::IncrementalHasher candidate_sha512 = file_sha512.clone();
        uint8_t buf[kIoBufSize];
        uint64_t remaining = chunk_len;
        while (remaining > 0) {
            const std::size_t want = static_cast<std::size_t>(
                std::min<uint64_t>(remaining, sizeof(buf)));
            if (!conn.recv_exact(buf, want, timeout_ms)) {
                error_out = "interrupted while downloading chunk bytes";
                return false;
            }
            chunk_sha256.update(buf, want);
            candidate_sha512.update(buf, want);

            std::size_t off = 0;
            while (off < want) {
                const ssize_t w = ::write(out_fd, buf + off, want - off);
                if (w > 0) {
                    off += static_cast<std::size_t>(w);
                } else if (w < 0 && errno == EINTR) {
                    continue;
                } else {
                    error_out = "failed writing output file";
                    return false;
                }
            }
            remaining -= want;
        }

        const auto digest = chunk_sha256.finalize();
        if (digest.size() != chunk.expected_sha256.size() ||
            std::memcmp(digest.data(), chunk.expected_sha256.data(),
                        digest.size()) != 0) {
            error_out = "downloaded chunk SHA-256 mismatch";
            return false;
        }
        file_sha512 = std::move(candidate_sha512);
        return true;
    } catch (const std::exception& e) {
        error_out = e.what();
        return false;
    }
}

} // namespace dfg::client
