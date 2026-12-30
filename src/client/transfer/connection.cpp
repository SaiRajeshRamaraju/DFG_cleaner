#include "client/transfer/connection.hpp"
#include "network/rpc/rpc_codec.hpp"
#include "network/rpc/rpc_frame.hpp"
#include "network/transport/tcp_transport.hpp"
#include "client/transfer/chunk_transfer.hpp"
#include "client/transfer/file_hasher.hpp"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstring>
#include <fcntl.h>
#include <filesystem>
#include <iostream>
#include <mutex>
#include <thread>
#include <unistd.h>
#include <vector>

namespace dfg::client {
namespace {
using namespace dfg::protocol;
std::atomic<uint64_t> g_dl_tmp_seq{0};
constexpr int kMaxChunkUploadAttempts = 3;
} // namespace

DfgClient::DfgClient(std::string head_host, uint16_t head_port,
                     int io_timeout_ms)
    : head_host_(std::move(head_host)), head_port_(head_port),
      io_timeout_ms_(io_timeout_ms) {
}

bool DfgClient::ping() const {
    try {
        dfg::net::TcpStream stream =
            dfg::net::TcpConnector::connect(head_host_, head_port_, 5000);
        if (!send_frame(stream, MsgType::PING, nullptr, 0, io_timeout_ms_)) {
            return false;
        }
        MessageHeader hdr{};
        std::vector<uint8_t> payload;
        return recv_frame(stream, hdr, payload, MAX_CONTROL_PAYLOAD_LEN,
                          io_timeout_ms_) &&
               static_cast<MsgType>(hdr.msg_type) == MsgType::PONG;
    } catch (const std::exception&) {
        return false;
    }
}

std::optional<ServerConfigResponse>
DfgClient::get_server_config(uint64_t file_size_bytes) const {
    try {
        dfg::net::TcpStream stream =
            dfg::net::TcpConnector::connect(head_host_, head_port_, 5000);
        if (!send_frame(stream, MsgType::GET_SERVER_CONFIG,
                        encode(GetServerConfigRequest{file_size_bytes}),
                        io_timeout_ms_)) {
            return std::nullopt;
        }
        MessageHeader hdr{};
        std::vector<uint8_t> payload;
        if (!recv_frame(stream, hdr, payload, MAX_CONTROL_PAYLOAD_LEN,
                        io_timeout_ms_) ||
            static_cast<MsgType>(hdr.msg_type) != MsgType::SERVER_CONFIG_RESP) {
            return std::nullopt;
        }
        ServerConfigResponse resp;
        return (decode(payload.data(), payload.size(), resp) &&
                resp.chunk_size_bytes > 0)
                   ? std::optional<ServerConfigResponse>(resp)
                   : std::nullopt;
    } catch (const std::exception&) {
        return std::nullopt;
    }
}

UploadSummary DfgClient::upload_file(const std::string& local_path,
                                     const std::string& remote_name,
                                     const UploadOptions& options) const {
    UploadSummary summary;
    std::error_code ec;
    const uint64_t hinted_file_size =
        std::filesystem::file_size(local_path, ec);
    if (ec) {
        summary.error_message = "cannot stat file: " + local_path;
        return summary;
    }

    uint64_t effective_chunk_size = options.chunk_size_bytes;
    std::size_t effective_pool_size = options.pool_size;
    uint32_t effective_batch_size = options.manifest_batch_size;
    if (effective_chunk_size == 0 || effective_pool_size == 0 ||
        effective_batch_size == 0) {
        const auto srv_cfg = get_server_config(hinted_file_size);
        if (!srv_cfg.has_value()) {
            summary.error_message =
                "failed to fetch server config (GET_SERVER_CONFIG)";
            return summary;
        }
        if (effective_chunk_size == 0)
            effective_chunk_size = srv_cfg->chunk_size_bytes;
        if (effective_batch_size == 0)
            effective_batch_size =
                std::max<uint32_t>(1, srv_cfg->max_manifest_batch_size);
        if (effective_pool_size == 0)
            effective_pool_size =
                std::max<std::size_t>(1, srv_cfg->max_parallel_connections);
        else if (srv_cfg->max_parallel_connections > 0) {
            effective_pool_size = std::min<std::size_t>(
                effective_pool_size, srv_cfg->max_parallel_connections);
        }
    }
    summary.chunk_size_bytes = effective_chunk_size;

    std::vector<Sha256Digest> chunk_hashes;
    if (!compute_file_hashes(local_path, effective_chunk_size,
                             summary.file_size_bytes, summary.file_hash,
                             chunk_hashes, summary.error_message)) {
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

    RegisterUploadRequest reg_req{remote_name,
                                  summary.file_size_bytes,
                                  summary.file_hash,
                                  summary.chunk_count,
                                  effective_chunk_size,
                                  dfg::crypto::HashAlgorithm::Sha512,
                                  dfg::crypto::HashAlgorithm::Sha256};
    MessageHeader resp_hdr{};
    std::vector<uint8_t> resp_payload;
    if (!send_frame(ctrl, MsgType::REGISTER_UPLOAD, encode(reg_req),
                    options.io_timeout_ms) ||
        !recv_frame(ctrl, resp_hdr, resp_payload, MAX_CONTROL_PAYLOAD_LEN,
                    options.io_timeout_ms)) {
        summary.error_message = "REGISTER_UPLOAD RPC failed";
        return summary;
    }
    if (static_cast<MsgType>(resp_hdr.msg_type) !=
        MsgType::REGISTER_UPLOAD_ACK) {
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
    if (reg_ack.outcome != RegisterOutcome::WaitingForContent &&
        reg_ack.chunk_size_bytes != effective_chunk_size) {
        summary.error_message =
            "server returned unexpected chunk_size_bytes on registration";
        return summary;
    }

    if (reg_ack.outcome != RegisterOutcome::WaitingForContent) {
        const std::size_t batch_size =
            std::max<uint32_t>(1, effective_batch_size);
        for (std::size_t start = 0; start < chunk_hashes.size();
             start += batch_size) {
            const std::size_t end =
                std::min(chunk_hashes.size(), start + batch_size);
            RegisterManifestPartRequest part{
                summary.file_hash, static_cast<uint64_t>(start), {}};
            part.chunk_hashes.assign(
                chunk_hashes.begin() + static_cast<std::ptrdiff_t>(start),
                chunk_hashes.begin() + static_cast<std::ptrdiff_t>(end));
            if (!send_frame(ctrl, MsgType::REGISTER_MANIFEST_PART, encode(part),
                            options.io_timeout_ms) ||
                !recv_frame(ctrl, resp_hdr, resp_payload,
                            MAX_CONTROL_PAYLOAD_LEN, options.io_timeout_ms)) {
                summary.error_message = "failed REGISTER_MANIFEST_PART RPC";
                return summary;
            }
            if (static_cast<MsgType>(resp_hdr.msg_type) !=
                MsgType::REGISTER_MANIFEST_PART_ACK) {
                summary.error_message = format_error_payload(resp_payload);
                return summary;
            }
        }
        if (!send_frame(ctrl, MsgType::FINALIZE_MANIFEST,
                        encode(FinalizeManifestRequest{summary.file_hash}),
                        options.io_timeout_ms) ||
            !recv_frame(ctrl, resp_hdr, resp_payload, MAX_CONTROL_PAYLOAD_LEN,
                        options.io_timeout_ms)) {
            summary.error_message = "failed FINALIZE_MANIFEST RPC";
            return summary;
        }
        if (static_cast<MsgType>(resp_hdr.msg_type) !=
            MsgType::FINALIZE_MANIFEST_ACK) {
            summary.error_message = format_error_payload(resp_payload);
            return summary;
        }
        if (summary.chunk_count > 0) {
            const std::size_t workers = std::min<std::size_t>(
                std::max<std::size_t>(1, effective_pool_size),
                static_cast<std::size_t>(summary.chunk_count));
            std::atomic<uint64_t> next_index{0};
            std::atomic<bool> failed{false};
            std::mutex err_mutex;
            std::string first_error;
            std::vector<std::thread> threads;
            for (std::size_t w = 0; w < workers; ++w) {
                threads.emplace_back([&]() {
                    dfg::net::TcpStream conn;
                    try {
                        conn = dfg::net::TcpConnector::connect(
                            head_host_, head_port_, 5000);
                    } catch (const std::exception& e) {
                        failed.store(true);
                        std::lock_guard<std::mutex> lock(err_mutex);
                        if (first_error.empty())
                            first_error = e.what();
                        return;
                    }
                    while (!failed.load()) {
                        const uint64_t idx = next_index.fetch_add(1);
                        if (idx >= summary.chunk_count)
                            break;
                        const uint64_t offset = idx * effective_chunk_size;
                        const uint64_t len =
                            (idx + 1 < summary.chunk_count)
                                ? effective_chunk_size
                                : (summary.file_size_bytes - offset);
                        std::string err;
                        bool chunk_ok = false;
                        for (int attempt = 0;
                             attempt < kMaxChunkUploadAttempts &&
                             !failed.load();
                             ++attempt) {
                            if (!conn.is_valid()) {
                                try {
                                    conn = dfg::net::TcpConnector::connect(
                                        head_host_, head_port_, 5000);
                                } catch (const std::exception& e) {
                                    err = e.what();
                                    std::this_thread::sleep_for(
                                        std::chrono::milliseconds(
                                            50 * (attempt + 1)));
                                    continue;
                                }
                            }
                            if (upload_single_chunk(
                                    conn, local_path, summary.file_hash, idx,
                                    summary.file_size_bytes, offset, len,
                                    options.io_timeout_ms, err)) {
                                chunk_ok = true;
                                break;
                            }
                            conn.close();
                            if (attempt + 1 < kMaxChunkUploadAttempts &&
                                !failed.load()) {
                                std::this_thread::sleep_for(
                                    std::chrono::milliseconds(50 *
                                                              (attempt + 1)));
                            }
                        }
                        if (!chunk_ok) {
                            failed.store(true);
                            std::lock_guard<std::mutex> lock(err_mutex);
                            if (first_error.empty())
                                first_error = err;
                            break;
                        }
                    }
                });
            }
            for (auto& t : threads) {
                if (t.joinable())
                    t.join();
            }
            if (failed.load()) {
                summary.error_message = first_error;
                return summary;
            }
        }
        if (!send_frame(ctrl, MsgType::COMPLETE_UPLOAD,
                        encode(CompleteUploadRequest{summary.file_hash}),
                        options.io_timeout_ms) ||
            !recv_frame(ctrl, resp_hdr, resp_payload, MAX_CONTROL_PAYLOAD_LEN,
                        options.io_timeout_ms)) {
            summary.error_message = "failed COMPLETE_UPLOAD RPC";
            return summary;
        }
        if (static_cast<MsgType>(resp_hdr.msg_type) !=
            MsgType::COMPLETE_UPLOAD_ACK) {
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
            st->state == ContentState::GcEligible ||
            st->state == ContentState::Deleted) {
            summary.error_message =
                st->message.empty()
                    ? ("upload ended in state " + content_state_str(st->state))
                    : st->message;
            return summary;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }
    summary.error_message = "timed out waiting for whole-file verification";
    return summary;
}

DownloadSummary
DfgClient::download_file(const std::string& remote_name,
                         const std::string& local_out_path) const {
    DownloadSummary summary;
    const auto meta_opt = get_metadata(remote_name);
    if (!meta_opt.has_value()) {
        summary.error_message =
            "file not found or not yet committed: " + remote_name;
        return summary;
    }
    const auto& meta = *meta_opt;
    summary.file_hash = meta.file_hash;
    summary.file_size_bytes = meta.file_size_bytes;

    if (meta.file_size_bytes > 0) {
        if (meta.chunk_size_bytes == 0) {
            summary.error_message = "invalid metadata: chunk_size_bytes is 0";
            return summary;
        }
        const uint64_t expected_chunks =
            (meta.file_size_bytes - 1) / meta.chunk_size_bytes + 1;
        if (meta.chunks.size() != expected_chunks) {
            summary.error_message =
                "invalid metadata: chunk count does not match file size";
            return summary;
        }
    } else if (!meta.chunks.empty()) {
        summary.error_message =
            "invalid metadata: empty file must have zero chunks";
        return summary;
    }

    const uint64_t seq = g_dl_tmp_seq.fetch_add(1, std::memory_order_relaxed);
    const std::string tmp_path = local_out_path + ".part." +
                                 std::to_string(::getpid()) + "." +
                                 std::to_string(seq);
    const int out_fd = ::open(tmp_path.c_str(),
                              O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, 0644);
    if (out_fd < 0) {
        summary.error_message = "cannot open output file: " + tmp_path;
        return summary;
    }

    dfg::crypto::IncrementalHasher file_sha512(
        dfg::crypto::HashAlgorithm::Sha512);
    uint64_t total_written = 0;
    for (std::size_t i = 0; i < meta.chunks.size(); ++i) {
        const auto& chunk = meta.chunks[i];
        if (chunk.chunk_index != i || chunk.expected_size == 0 ||
            chunk.expected_size > meta.file_size_bytes - total_written) {
            ::close(out_fd);
            ::unlink(tmp_path.c_str());
            summary.error_message = "invalid metadata: chunk index or size "
                                    "inconsistency at index " +
                                    std::to_string(i);
            return summary;
        }
        if (chunk.replicas.empty()) {
            ::close(out_fd);
            ::unlink(tmp_path.c_str());
            summary.error_message = "no replicas available for chunk " +
                                    std::to_string(chunk.chunk_index);
            return summary;
        }
        bool chunk_ok = false;
        std::string last_err;
        for (const auto& replica : chunk.replicas) {
            const auto chunk_off = static_cast<off_t>(total_written);
            if (::lseek(out_fd, chunk_off, SEEK_SET) < 0 ||
                ::ftruncate(out_fd, chunk_off) < 0) {
                last_err = "failed seeking output file for retry";
                break;
            }
            if (download_chunk_from_replica(replica, meta.file_hash, chunk,
                                            out_fd, file_sha512, io_timeout_ms_,
                                            last_err)) {
                total_written += chunk.expected_size;
                chunk_ok = true;
                break;
            }
        }
        if (!chunk_ok) {
            ::close(out_fd);
            ::unlink(tmp_path.c_str());
            summary.error_message = last_err;
            return summary;
        }
    }
    if (::close(out_fd) != 0) {
        ::unlink(tmp_path.c_str());
        summary.error_message = "failed closing output file";
        return summary;
    }

    const auto digest = file_sha512.finalize();
    if (total_written != meta.file_size_bytes ||
        digest.size() != meta.file_hash.size() ||
        std::memcmp(digest.data(), meta.file_hash.data(), digest.size()) != 0) {
        ::unlink(tmp_path.c_str());
        summary.error_message =
            "downloaded whole-file SHA-512 verification failed";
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

std::optional<MetadataResponse>
DfgClient::get_metadata(const std::string& remote_name) const {
    try {
        dfg::net::TcpStream stream =
            dfg::net::TcpConnector::connect(head_host_, head_port_, 5000);
        if (!send_frame(stream, MsgType::GET_METADATA,
                        encode(GetMetadataRequest{remote_name}),
                        io_timeout_ms_)) {
            return std::nullopt;
        }
        MessageHeader hdr{};
        std::vector<uint8_t> payload;
        if (!recv_frame(stream, hdr, payload, MAX_CONTROL_PAYLOAD_LEN,
                        io_timeout_ms_) ||
            static_cast<MsgType>(hdr.msg_type) != MsgType::METADATA_RESP) {
            return std::nullopt;
        }
        MetadataResponse resp;
        return decode(payload.data(), payload.size(), resp)
                   ? std::optional<MetadataResponse>(resp)
                   : std::nullopt;
    } catch (const std::exception&) {
        return std::nullopt;
    }
}

std::optional<UploadStatusResponse>
DfgClient::get_upload_status(const Sha512Digest& file_hash) const {
    try {
        dfg::net::TcpStream stream =
            dfg::net::TcpConnector::connect(head_host_, head_port_, 5000);
        if (!send_frame(stream, MsgType::GET_UPLOAD_STATUS,
                        encode(GetUploadStatusRequest{file_hash}),
                        io_timeout_ms_)) {
            return std::nullopt;
        }
        MessageHeader hdr{};
        std::vector<uint8_t> payload;
        if (!recv_frame(stream, hdr, payload, MAX_CONTROL_PAYLOAD_LEN,
                        io_timeout_ms_) ||
            static_cast<MsgType>(hdr.msg_type) != MsgType::UPLOAD_STATUS_RESP) {
            return std::nullopt;
        }
        UploadStatusResponse resp;
        return decode(payload.data(), payload.size(), resp)
                   ? std::optional<UploadStatusResponse>(resp)
                   : std::nullopt;
    } catch (const std::exception&) {
        return std::nullopt;
    }
}

std::optional<ListFilesResponse>
DfgClient::list_files(uint32_t limit, const std::string& cursor) const {
    try {
        dfg::net::TcpStream stream =
            dfg::net::TcpConnector::connect(head_host_, head_port_, 5000);
        if (!send_frame(stream, MsgType::LIST_FILES,
                        encode(ListFilesRequest{limit, cursor}),
                        io_timeout_ms_)) {
            return std::nullopt;
        }
        MessageHeader hdr{};
        std::vector<uint8_t> payload;
        if (!recv_frame(stream, hdr, payload, MAX_CONTROL_PAYLOAD_LEN,
                        io_timeout_ms_) ||
            static_cast<MsgType>(hdr.msg_type) != MsgType::LIST_FILES_RESP) {
            return std::nullopt;
        }
        ListFilesResponse resp;
        return decode(payload.data(), payload.size(), resp)
                   ? std::optional<ListFilesResponse>(resp)
                   : std::nullopt;
    } catch (const std::exception&) {
        return std::nullopt;
    }
}

std::optional<DeleteFileResponse>
DfgClient::delete_file(const std::string& remote_name) const {
    try {
        dfg::net::TcpStream stream =
            dfg::net::TcpConnector::connect(head_host_, head_port_, 5000);
        if (!send_frame(stream, MsgType::DELETE_FILE,
                        encode(DeleteFileRequest{remote_name}),
                        io_timeout_ms_)) {
            return std::nullopt;
        }
        MessageHeader hdr{};
        std::vector<uint8_t> payload;
        if (!recv_frame(stream, hdr, payload, MAX_CONTROL_PAYLOAD_LEN,
                        io_timeout_ms_) ||
            static_cast<MsgType>(hdr.msg_type) != MsgType::DELETE_ACK) {
            return std::nullopt;
        }
        DeleteFileResponse resp;
        return decode(payload.data(), payload.size(), resp)
                   ? std::optional<DeleteFileResponse>(resp)
                   : std::nullopt;
    } catch (const std::exception&) {
        return std::nullopt;
    }
}

} // namespace dfg::client

int client::connect_to(const std::string& host, int port) {
    try {
        return dfg::net::TcpConnector::connect(host,
                                               static_cast<uint16_t>(port))
            .take_socket()
            .release();
    } catch (const std::exception& e) {
        std::cerr << "[Client] connect failed: " << e.what() << "\n";
        return -1;
    }
}

int client::file_upload(const std::string& file, const std::string& server_ip,
                        int port) {
    dfg::client::DfgClient c(server_ip, static_cast<uint16_t>(port));
    const auto res =
        c.upload_file(file, std::filesystem::path(file).filename().string());
    if (!res.ok) {
        std::cerr << "[Client] upload failed: " << res.error_message << "\n";
        return -1;
    }
    std::cout << "Upload OK ("
              << dfg::protocol::content_state_str(res.final_state)
              << ") SHA-512: " << dfg::crypto::digest_to_hex(res.file_hash)
              << "\n";
    return 0;
}

int client::file_download(const std::string& remote_name,
                          const std::string& server_ip, int port) {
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
    if (c.ping())
        std::cout << "PONG from " << host << ":" << port << "\n";
    else
        std::cerr << "[Client] PING failed to " << host << ":" << port << "\n";
}
