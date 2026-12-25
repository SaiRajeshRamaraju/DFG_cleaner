#include "connection.hpp"
#include "../network/socket.hpp"

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstring>
#include <fcntl.h>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <mutex>
#include <thread>
#include <unistd.h>
#include <vector>

namespace dfg::client {
namespace {

using namespace dfg::protocol;

constexpr std::size_t kIoBufSize = 65536;

std::string format_error_payload(const std::vector<uint8_t>& payload) {
    ErrorPayload err;
    if (decode(payload.data(), payload.size(), err)) {
        return err.message;
    }
    return "unparseable error response";
}

bool compute_file_hashes(const std::string& path,
                         uint64_t chunk_size,
                         uint64_t& file_size_out,
                         Sha512Digest& file_hash_out,
                         std::vector<Sha256Digest>& chunk_hashes_out,
                         std::string& error_out) {
    file_size_out = 0;
    chunk_hashes_out.clear();

    const int fd = ::open(path.c_str(), O_RDONLY | O_CLOEXEC);
    if (fd < 0) {
        error_out = "cannot open file: " + path;
        return false;
    }

    try {
        dfg::crypto::IncrementalHasher file_hasher(dfg::crypto::HashAlgorithm::Sha512);
        dfg::crypto::IncrementalHasher chunk_hasher(dfg::crypto::HashAlgorithm::Sha256);
        uint64_t chunk_bytes = 0;
        uint8_t buf[kIoBufSize];

        while (true) {
            const std::size_t want = static_cast<std::size_t>(
                std::min<uint64_t>(sizeof(buf), chunk_size - chunk_bytes));
            const ssize_t n = ::read(fd, buf, want);
            if (n > 0) {
                const auto got = static_cast<std::size_t>(n);
                file_hasher.update(buf, got);
                chunk_hasher.update(buf, got);
                file_size_out += got;
                chunk_bytes += got;

                if (chunk_bytes == chunk_size) {
                    const auto d = chunk_hasher.finalize();
                    Sha256Digest ch{};
                    std::memcpy(ch.data(), d.data(), ch.size());
                    chunk_hashes_out.push_back(ch);
                    chunk_hasher.reset();
                    chunk_bytes = 0;
                }
                continue;
            }
            if (n == 0) {
                break;
            }
            if (errno == EINTR) {
                continue;
            }
            ::close(fd);
            error_out = "failed reading file during hashing";
            return false;
        }

        if (chunk_bytes > 0) {
            const auto d = chunk_hasher.finalize();
            Sha256Digest ch{};
            std::memcpy(ch.data(), d.data(), ch.size());
            chunk_hashes_out.push_back(ch);
        }

        const auto fd_raw = file_hasher.finalize();
        std::memcpy(file_hash_out.data(), fd_raw.data(), file_hash_out.size());
        ::close(fd);
        return true;
    } catch (const std::exception& e) {
        ::close(fd);
        error_out = e.what();
        return false;
    }
}

bool upload_single_chunk(dfg::net::TcpStream& stream,
                         const std::string& local_path,
                         const Sha512Digest& file_hash,
                         uint64_t order_id,
                         uint64_t file_size,
                         uint64_t offset,
                         uint64_t chunk_size,
                         int timeout_ms,
                         std::string& error_out) {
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

    const UploadChunkPrefix prefix{file_hash, order_id, file_size, chunk_size};
    const auto prefix_bytes = encode_prefix(prefix);
    const auto hdr_bytes = encode_header(make_header(
        MsgType::UPLOAD_CHUNK,
        UPLOAD_CHUNK_PREFIX_SIZE + chunk_size));

    if (!stream.send_all(hdr_bytes.data(), hdr_bytes.size(), timeout_ms) ||
        !stream.send_all(prefix_bytes.data(), prefix_bytes.size(), timeout_ms)) {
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
            if (!stream.send_all(buf, static_cast<std::size_t>(n), timeout_ms)) {
                ::close(fd);
                error_out = "failed streaming chunk bytes to head server";
                return false;
            }
            remaining -= static_cast<uint64_t>(n);
            continue;
        }
        if (n < 0 && errno == EINTR) {
            continue;
        }
        ::close(fd);
        error_out = "unexpected EOF reading local file chunk";
        return false;
    }
    ::close(fd);

    MessageHeader resp_hdr{};
    std::vector<uint8_t> resp_payload;
    if (!recv_frame(stream, resp_hdr, resp_payload, MAX_CONTROL_PAYLOAD_LEN, timeout_ms)) {
        error_out = "failed reading UPLOAD_ACK response";
        return false;
    }

    if (static_cast<MsgType>(resp_hdr.msg_type) != MsgType::UPLOAD_ACK) {
        error_out = format_error_payload(resp_payload);
        return false;
    }

    UploadAckResponse ack;
    if (!decode(resp_payload.data(), resp_payload.size(), ack) ||
        ack.file_hash != file_hash ||
        ack.chunk_index != order_id) {
        error_out = "mismatched UPLOAD_ACK metadata";
        return false;
    }
    return true;
}

bool download_chunk_from_replica(const NodeEndpoint& replica,
                                 const Sha512Digest& file_hash,
                                 const ChunkLocationInfo& chunk,
                                 int out_fd,
                                 dfg::crypto::IncrementalHasher& file_sha512,
                                 int timeout_ms,
                                 std::string& error_out) {
    try {
        dfg::net::TcpStream conn = dfg::net::TcpConnector::connect(replica.host, replica.port, 5000);
        DownloadChunkRequest req{file_hash, chunk.chunk_index};
        if (!send_frame(conn, MsgType::DOWNLOAD_CHUNK, encode(req), timeout_ms)) {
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
            hdr.payload_len != DOWNLOAD_RESP_PREFIX_SIZE + chunk.expected_size) {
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

        dfg::crypto::IncrementalHasher chunk_sha256(dfg::crypto::HashAlgorithm::Sha256);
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
            file_sha512.update(buf, want);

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
            std::memcmp(digest.data(), chunk.expected_sha256.data(), digest.size()) != 0) {
            error_out = "downloaded chunk SHA-256 mismatch";
            return false;
        }
        return true;
    } catch (const std::exception& e) {
        error_out = e.what();
        return false;
    }
}

} // namespace

DfgClient::DfgClient(std::string head_host, uint16_t head_port, int io_timeout_ms)
    : head_host_(std::move(head_host)),
      head_port_(head_port),
      io_timeout_ms_(io_timeout_ms) {}

bool DfgClient::ping() const {
    try {
        dfg::net::TcpStream stream = dfg::net::TcpConnector::connect(head_host_, head_port_, 5000);
        if (!send_frame(stream, MsgType::PING, nullptr, 0, io_timeout_ms_)) {
            return false;
        }
        MessageHeader resp_hdr{};
        std::vector<uint8_t> resp_payload;
        if (!recv_frame(stream, resp_hdr, resp_payload, MAX_CONTROL_PAYLOAD_LEN, io_timeout_ms_)) {
            return false;
        }
        return static_cast<MsgType>(resp_hdr.msg_type) == MsgType::PONG;
    } catch (const std::exception&) {
        return false;
    }
}

UploadSummary DfgClient::upload_file(const std::string& local_path,
                                     const std::string& remote_name,
                                     const UploadOptions& options) const {
    UploadSummary summary;
    if (options.chunk_size_bytes == 0) {
        summary.error_message = "chunk_size_bytes must be positive";
        return summary;
    }

    std::vector<Sha256Digest> chunk_hashes;
    if (!compute_file_hashes(local_path,
                             options.chunk_size_bytes,
                             summary.file_size_bytes,
                             summary.file_hash,
                             chunk_hashes,
                             summary.error_message)) {
        return summary;
    }
    summary.chunk_count = chunk_hashes.size();

    dfg::net::TcpStream ctrl;
    try {
        ctrl = dfg::net::TcpConnector::connect(head_host_, head_port_, 5000);
    } catch (const std::exception& e) {
        summary.error_message = e.what();
        return summary;
    }

    // 1. REGISTER_UPLOAD
    RegisterUploadRequest reg_req{
        remote_name,
        summary.file_size_bytes,
        summary.file_hash,
        summary.chunk_count,
        options.chunk_size_bytes,
        dfg::crypto::HashAlgorithm::Sha512,
        dfg::crypto::HashAlgorithm::Sha256
    };
    if (!send_frame(ctrl, MsgType::REGISTER_UPLOAD, encode(reg_req), options.io_timeout_ms)) {
        summary.error_message = "failed sending REGISTER_UPLOAD";
        return summary;
    }

    MessageHeader resp_hdr{};
    std::vector<uint8_t> resp_payload;
    if (!recv_frame(ctrl, resp_hdr, resp_payload, MAX_CONTROL_PAYLOAD_LEN, options.io_timeout_ms)) {
        summary.error_message = "failed reading REGISTER_UPLOAD_ACK";
        return summary;
    }
    if (static_cast<MsgType>(resp_hdr.msg_type) != MsgType::REGISTER_UPLOAD_ACK) {
        summary.error_message = format_error_payload(resp_payload);
        return summary;
    }

    RegisterUploadResponse reg_ack;
    if (!decode(resp_payload.data(), resp_payload.size(), reg_ack)) {
        summary.error_message = "invalid REGISTER_UPLOAD_ACK payload";
        return summary;
    }
    summary.outcome = reg_ack.outcome;
    summary.final_state = reg_ack.state;

    if (reg_ack.outcome == RegisterOutcome::DedupCommitted) {
        summary.ok = true;
        return summary;
    }

    if (reg_ack.outcome != RegisterOutcome::WaitingForContent) {
        // 2. Batched REGISTER_MANIFEST_PART
        const std::size_t batch_size = std::max<uint32_t>(1, options.manifest_batch_size);
        for (std::size_t start = 0; start < chunk_hashes.size(); start += batch_size) {
            const std::size_t end = std::min(chunk_hashes.size(), start + batch_size);
            RegisterManifestPartRequest part;
            part.file_hash = summary.file_hash;
            part.start_chunk_index = static_cast<uint64_t>(start);
            part.chunk_hashes.assign(chunk_hashes.begin() + static_cast<std::ptrdiff_t>(start),
                                     chunk_hashes.begin() + static_cast<std::ptrdiff_t>(end));

            if (!send_frame(ctrl, MsgType::REGISTER_MANIFEST_PART, encode(part), options.io_timeout_ms) ||
                !recv_frame(ctrl, resp_hdr, resp_payload, MAX_CONTROL_PAYLOAD_LEN, options.io_timeout_ms)) {
                summary.error_message = "failed REGISTER_MANIFEST_PART RPC";
                return summary;
            }
            if (static_cast<MsgType>(resp_hdr.msg_type) != MsgType::REGISTER_MANIFEST_PART_ACK) {
                summary.error_message = format_error_payload(resp_payload);
                return summary;
            }
        }

        // 3. FINALIZE_MANIFEST
        FinalizeManifestRequest fin_req{summary.file_hash};
        if (!send_frame(ctrl, MsgType::FINALIZE_MANIFEST, encode(fin_req), options.io_timeout_ms) ||
            !recv_frame(ctrl, resp_hdr, resp_payload, MAX_CONTROL_PAYLOAD_LEN, options.io_timeout_ms)) {
            summary.error_message = "failed FINALIZE_MANIFEST RPC";
            return summary;
        }
        if (static_cast<MsgType>(resp_hdr.msg_type) != MsgType::FINALIZE_MANIFEST_ACK) {
            summary.error_message = format_error_payload(resp_payload);
            return summary;
        }

        // 4. Bounded parallel persistent TCP pool for UPLOAD_CHUNK
        if (summary.chunk_count > 0) {
            const std::size_t workers = std::min<std::size_t>(
                std::max<std::size_t>(1, options.pool_size),
                static_cast<std::size_t>(summary.chunk_count));

            std::atomic<uint64_t> next_index{0};
            std::atomic<bool> failed{false};
            std::mutex err_mutex;
            std::string first_error;

            std::vector<std::thread> threads;
            threads.reserve(workers);
            for (std::size_t w = 0; w < workers; ++w) {
                threads.emplace_back([&]() {
                    dfg::net::TcpStream conn;
                    try {
                        conn = dfg::net::TcpConnector::connect(head_host_, head_port_, 5000);
                    } catch (const std::exception& e) {
                        failed.store(true);
                        std::lock_guard<std::mutex> lock(err_mutex);
                        if (first_error.empty()) first_error = e.what();
                        return;
                    }

                    while (!failed.load()) {
                        const uint64_t idx = next_index.fetch_add(1);
                        if (idx >= summary.chunk_count) {
                            break;
                        }
                        const uint64_t offset = idx * options.chunk_size_bytes;
                        const uint64_t len = (idx + 1 < summary.chunk_count)
                            ? options.chunk_size_bytes
                            : (summary.file_size_bytes - offset);

                        std::string err;
                        if (!upload_single_chunk(conn,
                                                 local_path,
                                                 summary.file_hash,
                                                 idx,
                                                 summary.file_size_bytes,
                                                 offset,
                                                 len,
                                                 options.io_timeout_ms,
                                                 err)) {
                            failed.store(true);
                            std::lock_guard<std::mutex> lock(err_mutex);
                            if (first_error.empty()) first_error = err;
                            break;
                        }
                    }
                });
            }

            for (auto& t : threads) {
                if (t.joinable()) t.join();
            }

            if (failed.load()) {
                summary.error_message = first_error;
                return summary;
            }
        }

        // 5. COMPLETE_UPLOAD
        CompleteUploadRequest comp_req{summary.file_hash};
        if (!send_frame(ctrl, MsgType::COMPLETE_UPLOAD, encode(comp_req), options.io_timeout_ms) ||
            !recv_frame(ctrl, resp_hdr, resp_payload, MAX_CONTROL_PAYLOAD_LEN, options.io_timeout_ms)) {
            summary.error_message = "failed COMPLETE_UPLOAD RPC";
            return summary;
        }
        if (static_cast<MsgType>(resp_hdr.msg_type) != MsgType::COMPLETE_UPLOAD_ACK) {
            summary.error_message = format_error_payload(resp_payload);
            return summary;
        }
        CompleteUploadResponse comp_ack;
        if (decode(resp_payload.data(), resp_payload.size(), comp_ack)) {
            summary.final_state = comp_ack.state;
            if (comp_ack.state == ContentState::Committed) {
                summary.ok = true;
                return summary;
            }
        }
    }

    // 6. Poll GET_UPLOAD_STATUS until COMMITTED or VERIFICATION_FAILED
    const auto deadline = std::chrono::steady_clock::now() +
                          std::chrono::milliseconds(options.verify_timeout_ms);
    while (std::chrono::steady_clock::now() < deadline) {
        const auto st = get_upload_status(summary.file_hash);
        if (!st.has_value()) {
            summary.error_message = "failed polling GET_UPLOAD_STATUS";
            return summary;
        }
        summary.final_state = st->state;
        if (st->state == ContentState::Committed) {
            summary.ok = true;
            return summary;
        }
        if (st->state == ContentState::VerificationFailed ||
            st->state == ContentState::Expired ||
            st->state == ContentState::Deleted) {
            summary.error_message = st->message.empty()
                ? ("upload ended in state " + content_state_str(st->state))
                : st->message;
            return summary;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }

    summary.error_message = "timed out waiting for whole-file verification";
    return summary;
}

DownloadSummary DfgClient::download_file(const std::string& remote_name,
                                         const std::string& local_out_path) const {
    DownloadSummary summary;
    const auto meta_opt = get_metadata(remote_name);
    if (!meta_opt.has_value()) {
        summary.error_message = "file not found or not yet committed: " + remote_name;
        return summary;
    }
    const auto& meta = *meta_opt;
    summary.file_hash = meta.file_hash;
    summary.file_size_bytes = meta.file_size_bytes;

    const std::string tmp_path = local_out_path + ".part." + std::to_string(::getpid());
    const int out_fd = ::open(tmp_path.c_str(), O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, 0644);
    if (out_fd < 0) {
        summary.error_message = "cannot open output file: " + tmp_path;
        return summary;
    }

    dfg::crypto::IncrementalHasher file_sha512(dfg::crypto::HashAlgorithm::Sha512);
    uint64_t total_written = 0;

    for (const auto& chunk : meta.chunks) {
        bool chunk_ok = false;
        std::string last_err;
        for (const auto& replica : chunk.replicas) {
            // Rewind output file to chunk boundary on replica retry.
            const off_t chunk_off = static_cast<off_t>(total_written);
            if (::lseek(out_fd, chunk_off, SEEK_SET) < 0 || ::ftruncate(out_fd, chunk_off) < 0) {
                last_err = "failed seeking output file for retry";
                break;
            }
            if (download_chunk_from_replica(replica,
                                            meta.file_hash,
                                            chunk,
                                            out_fd,
                                            file_sha512,
                                            io_timeout_ms_,
                                            last_err)) {
                total_written += chunk.expected_size;
                chunk_ok = true;
                break;
            }
        }
        if (!chunk_ok) {
            ::close(out_fd);
            ::unlink(tmp_path.c_str());
            summary.error_message = last_err.empty() ? "failed downloading chunk" : last_err;
            return summary;
        }
    }

    ::close(out_fd);

    const auto digest = file_sha512.finalize();
    if (total_written != meta.file_size_bytes ||
        digest.size() != meta.file_hash.size() ||
        std::memcmp(digest.data(), meta.file_hash.data(), digest.size()) != 0) {
        ::unlink(tmp_path.c_str());
        summary.error_message = "downloaded whole-file SHA-512 verification failed";
        return summary;
    }

    if (::rename(tmp_path.c_str(), local_out_path.c_str()) < 0) {
        ::unlink(tmp_path.c_str());
        summary.error_message = "failed finalizing output file rename";
        return summary;
    }

    summary.ok = true;
    return summary;
}

std::optional<MetadataResponse> DfgClient::get_metadata(const std::string& remote_name) const {
    try {
        dfg::net::TcpStream stream = dfg::net::TcpConnector::connect(head_host_, head_port_, 5000);
        GetMetadataRequest req{remote_name};
        if (!send_frame(stream, MsgType::GET_METADATA, encode(req), io_timeout_ms_)) {
            return std::nullopt;
        }
        MessageHeader hdr{};
        std::vector<uint8_t> payload;
        if (!recv_frame(stream, hdr, payload, MAX_CONTROL_PAYLOAD_LEN, io_timeout_ms_) ||
            static_cast<MsgType>(hdr.msg_type) != MsgType::METADATA_RESP) {
            return std::nullopt;
        }
        MetadataResponse resp;
        if (!decode(payload.data(), payload.size(), resp)) {
            return std::nullopt;
        }
        return resp;
    } catch (const std::exception&) {
        return std::nullopt;
    }
}

std::optional<UploadStatusResponse> DfgClient::get_upload_status(const Sha512Digest& file_hash) const {
    try {
        dfg::net::TcpStream stream = dfg::net::TcpConnector::connect(head_host_, head_port_, 5000);
        GetUploadStatusRequest req{file_hash};
        if (!send_frame(stream, MsgType::GET_UPLOAD_STATUS, encode(req), io_timeout_ms_)) {
            return std::nullopt;
        }
        MessageHeader hdr{};
        std::vector<uint8_t> payload;
        if (!recv_frame(stream, hdr, payload, MAX_CONTROL_PAYLOAD_LEN, io_timeout_ms_) ||
            static_cast<MsgType>(hdr.msg_type) != MsgType::UPLOAD_STATUS_RESP) {
            return std::nullopt;
        }
        UploadStatusResponse resp;
        if (!decode(payload.data(), payload.size(), resp)) {
            return std::nullopt;
        }
        return resp;
    } catch (const std::exception&) {
        return std::nullopt;
    }
}

std::optional<ListFilesResponse> DfgClient::list_files(uint32_t limit,
                                                       const std::string& cursor) const {
    try {
        dfg::net::TcpStream stream = dfg::net::TcpConnector::connect(head_host_, head_port_, 5000);
        ListFilesRequest req{limit, cursor};
        if (!send_frame(stream, MsgType::LIST_FILES, encode(req), io_timeout_ms_)) {
            return std::nullopt;
        }
        MessageHeader hdr{};
        std::vector<uint8_t> payload;
        if (!recv_frame(stream, hdr, payload, MAX_CONTROL_PAYLOAD_LEN, io_timeout_ms_) ||
            static_cast<MsgType>(hdr.msg_type) != MsgType::LIST_FILES_RESP) {
            return std::nullopt;
        }
        ListFilesResponse resp;
        if (!decode(payload.data(), payload.size(), resp)) {
            return std::nullopt;
        }
        return resp;
    } catch (const std::exception&) {
        return std::nullopt;
    }
}

std::optional<DeleteFileResponse> DfgClient::delete_file(const std::string& remote_name) const {
    try {
        dfg::net::TcpStream stream = dfg::net::TcpConnector::connect(head_host_, head_port_, 5000);
        DeleteFileRequest req{remote_name};
        if (!send_frame(stream, MsgType::DELETE_FILE, encode(req), io_timeout_ms_)) {
            return std::nullopt;
        }
        MessageHeader hdr{};
        std::vector<uint8_t> payload;
        if (!recv_frame(stream, hdr, payload, MAX_CONTROL_PAYLOAD_LEN, io_timeout_ms_) ||
            static_cast<MsgType>(hdr.msg_type) != MsgType::DELETE_ACK) {
            return std::nullopt;
        }
        DeleteFileResponse resp;
        if (!decode(payload.data(), payload.size(), resp)) {
            return std::nullopt;
        }
        return resp;
    } catch (const std::exception&) {
        return std::nullopt;
    }
}

} // namespace dfg::client

// --- Compatibility free-function wrappers ---

int client::connect_to(const std::string& host, int port) {
    try {
        dfg::net::TcpStream stream = dfg::net::TcpConnector::connect(host, static_cast<uint16_t>(port));
        return stream.take_socket().release();
    } catch (const std::exception& e) {
        std::cerr << "[Client] connect failed: " << e.what() << "\n";
        return -1;
    }
}

int client::file_upload(const std::string& file, const std::string& server_ip, int port) {
    dfg::client::DfgClient c(server_ip, static_cast<uint16_t>(port));
    const std::string remote = std::filesystem::path(file).filename().string();
    const auto res = c.upload_file(file, remote);
    if (!res.ok) {
        std::cerr << "[Client] upload failed: " << res.error_message << "\n";
        return -1;
    }
    std::cout << "Upload OK (" << dfg::protocol::content_state_str(res.final_state)
              << ") SHA-512: " << dfg::crypto::digest_to_hex(res.file_hash) << "\n";
    return 0;
}

int client::file_download(const std::string& remote_name, const std::string& server_ip, int port) {
    dfg::client::DfgClient c(server_ip, static_cast<uint16_t>(port));
    const auto res = c.download_file(remote_name, remote_name);
    if (!res.ok) {
        std::cerr << "[Client] download failed: " << res.error_message << "\n";
        return -1;
    }
    std::cout << "Download OK (" << res.file_size_bytes << " bytes) SHA-512: "
              << dfg::crypto::digest_to_hex(res.file_hash) << "\n";
    return 0;
}

void client::ping(const std::string& host, int port) {
    dfg::client::DfgClient c(host, static_cast<uint16_t>(port));
    if (c.ping()) {
        std::cout << "PONG from " << host << ":" << port << "\n";
    } else {
        std::cerr << "[Client] PING failed to " << host << ":" << port << "\n";
    }
}
