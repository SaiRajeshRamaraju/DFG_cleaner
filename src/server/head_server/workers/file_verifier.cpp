#include "server/head_server/workers/file_verifier.hpp"

#include "network/rpc/rpc_codec.hpp"
#include "network/rpc/rpc_frame.hpp"
#include "network/transport/tcp_transport.hpp"

#include <algorithm>
#include <array>
#include <cstring>
#include <limits>
#include <vector>

namespace dfg::head_server {
namespace {

using namespace dfg::protocol;

constexpr std::size_t kReadScratchSize = 65536;

// Downloads chunk_plan from accepted replicas starting at
// preferred_replica_offset, validates framed size and SHA-256, and advances
// file_sha512 via a clone only on success. Sets bytes_added_out or
// error_out.
bool fetch_and_verify_chunk(
    const dfg::metadata::VerificationChunkPlan& chunk_plan,
    const Sha512Digest& file_hash, std::size_t preferred_replica_offset,
    dfg::crypto::IncrementalHasher& file_sha512, uint64_t& bytes_added_out,
    int timeout_ms, std::string& error_out) {
    bytes_added_out = 0;
    if (chunk_plan.replicas.empty()) {
        error_out = "no accepted replicas for chunk " +
                    std::to_string(chunk_plan.chunk_index);
        return false;
    }

    if (chunk_plan.expected_size >
        std::numeric_limits<uint64_t>::max() - DOWNLOAD_RESP_PREFIX_SIZE) {
        error_out = "expected chunk size overflows frame length at index " +
                    std::to_string(chunk_plan.chunk_index);
        return false;
    }

    const std::size_t num_replicas = chunk_plan.replicas.size();
    const int connect_timeout_ms =
        (timeout_ms > 0) ? std::min(timeout_ms, 5000) : 5000;
    for (std::size_t r = 0; r < num_replicas; ++r) {
        const auto& replica =
            chunk_plan.replicas[(preferred_replica_offset + r) % num_replicas];
        try {
            dfg::net::TcpStream conn = dfg::net::TcpConnector::connect(
                replica.host, replica.port, connect_timeout_ms);
            if (!send_frame(conn, MsgType::DOWNLOAD_CHUNK,
                            encode(DownloadChunkRequest{
                                file_hash, chunk_plan.chunk_index}),
                            timeout_ms)) {
                continue;
            }
            std::array<uint8_t, RPC_HEADER_SIZE> hdr_bytes{};
            if (!conn.recv_exact(hdr_bytes.data(), hdr_bytes.size(),
                                 timeout_ms))
                continue;
            MessageHeader hdr{};
            if (!decode_header(hdr_bytes.data(), hdr_bytes.size(), hdr) ||
                !validate_header(hdr) ||
                static_cast<MsgType>(hdr.msg_type) != MsgType::DOWNLOAD_RESP ||
                hdr.payload_len !=
                    DOWNLOAD_RESP_PREFIX_SIZE + chunk_plan.expected_size) {
                continue;
            }
            std::array<uint8_t, DOWNLOAD_RESP_PREFIX_SIZE> len_buf{};
            if (!conn.recv_exact(len_buf.data(), len_buf.size(), timeout_ms))
                continue;
            ByteReader len_r(len_buf.data(), len_buf.size());
            uint64_t chunk_len = 0;
            if (!len_r.read_u64(chunk_len) ||
                chunk_len != chunk_plan.expected_size)
                continue;

            dfg::crypto::IncrementalHasher chunk_sha256(
                dfg::crypto::HashAlgorithm::Sha256);
            dfg::crypto::IncrementalHasher candidate_sha512 =
                file_sha512.clone();
            uint8_t buf[kReadScratchSize];
            uint64_t remaining = chunk_len;
            bool ok = true;
            while (remaining > 0) {
                const std::size_t want = static_cast<std::size_t>(
                    std::min<uint64_t>(remaining, sizeof(buf)));
                if (!conn.recv_exact(buf, want, timeout_ms)) {
                    ok = false;
                    break;
                }
                chunk_sha256.update(buf, want);
                candidate_sha512.update(buf, want);
                remaining -= want;
            }
            if (!ok) {
                error_out = "stream interrupted while verifying chunk " +
                            std::to_string(chunk_plan.chunk_index);
                continue;
            }
            const auto digest = chunk_sha256.finalize();
            if (digest.size() != chunk_plan.expected_sha256.size() ||
                std::memcmp(digest.data(), chunk_plan.expected_sha256.data(),
                            digest.size()) != 0) {
                error_out = "chunk SHA-256 mismatch during whole-file "
                            "verification at index " +
                            std::to_string(chunk_plan.chunk_index);
                continue;
            }
            file_sha512 = std::move(candidate_sha512);
            bytes_added_out = chunk_len;
            return true;
        } catch (const std::exception& e) {
            error_out = e.what();
        }
    }

    if (error_out.empty()) {
        error_out =
            "failed to fetch chunk " + std::to_string(chunk_plan.chunk_index);
    }
    return false;
}

} // namespace

void verify_uploaded_file(const Sha512Digest& file_hash,
                          const std::string& head_id,
                          dfg::metadata::IMetadataStore& metadata,
                          int io_timeout_ms) {
    const auto plan_opt = metadata.get_verification_plan(file_hash);
    if (!plan_opt.has_value()) {
        metadata.mark_verification_failed(file_hash, head_id,
                                          "verification plan missing");
        return;
    }
    const auto& plan = *plan_opt;

    std::string last_error;
    bool verified = false;
    constexpr int kMaxVerifyAttempts = 2;

    for (int attempt = 0; attempt < kMaxVerifyAttempts && !verified;
         ++attempt) {
        dfg::crypto::IncrementalHasher file_sha512(
            dfg::crypto::HashAlgorithm::Sha512);
        uint64_t total_bytes = 0;
        bool ok = true;

        for (const auto& chunk : plan.chunks) {
            uint64_t chunk_bytes = 0;
            if (!fetch_and_verify_chunk(
                    chunk, file_hash, static_cast<std::size_t>(attempt),
                    file_sha512, chunk_bytes, io_timeout_ms, last_error)) {
                ok = false;
                break;
            }
            total_bytes += chunk_bytes;
        }
        if (!ok)
            continue;

        if (total_bytes != plan.file_size_bytes) {
            last_error = "reconstructed file size mismatch";
            break;
        }
        const auto digest = file_sha512.finalize();
        if (digest.size() != file_hash.size() ||
            std::memcmp(digest.data(), file_hash.data(), file_hash.size()) !=
                0) {
            last_error = "whole-file SHA-512 mismatch";
            break;
        }
        verified = true;
    }

    if (verified) {
        (void)metadata.commit_verified_content(file_hash, head_id);
    } else {
        (void)metadata.mark_verification_failed(file_hash, head_id, last_error);
    }
}

} // namespace dfg::head_server
