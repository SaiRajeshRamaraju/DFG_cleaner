#pragma once

#include "network/rpc/rpc.hpp"

#include <cstddef>
#include <cstdint>
#include <optional>
#include <string>

namespace dfg::client {

// Per-upload tuning options; zero fields use GET_SERVER_CONFIG defaults.
struct UploadOptions {
    uint64_t chunk_size_bytes = 0;
    std::size_t pool_size = 0;
    uint32_t manifest_batch_size = 0;
    int io_timeout_ms = 30000;
    int verify_timeout_ms = 60000;
};

// Result of upload_file(), including final state, hash, and chunk geometry.
struct UploadSummary {
    bool ok = false;
    dfg::protocol::RegisterOutcome outcome =
        dfg::protocol::RegisterOutcome::Created;
    dfg::protocol::ContentState final_state =
        dfg::protocol::ContentState::RegisteringManifest;
    dfg::protocol::Sha512Digest file_hash{};
    uint64_t file_size_bytes = 0;
    uint64_t chunk_size_bytes = 0;
    uint64_t chunk_count = 0;
    std::string error_message;
};

// Result of download_file(), including verified size and SHA-512 digest.
struct DownloadSummary {
    bool ok = false;
    uint64_t file_size_bytes = 0;
    dfg::protocol::Sha512Digest file_hash{};
    std::string error_message;
};

// RPC client for the head server and chunk replicas; opens per-call sockets.
class DfgClient {
public:
    // Stores head server endpoint and default RPC I/O timeout in ms.
    DfgClient(std::string head_host, uint16_t head_port,
              int io_timeout_ms = 30000);

    // Sends PING; returns true only if PONG is received (no exceptions).
    bool ping() const;

    // Fetches server upload defaults for file_size_bytes.
    // Returns std::nullopt on error or invalid chunk_size_bytes (0).
    std::optional<dfg::protocol::ServerConfigResponse>
    get_server_config(uint64_t file_size_bytes = 0) const;

    // Runs full upload flow: optional config fetch, hashing, registration,
    // manifest upload, parallel chunk transfer with retries, completion, and
    // verification polling. Sets ok=true only when state reaches Committed.
    UploadSummary upload_file(const std::string& local_path,
                              const std::string& remote_name,
                              const UploadOptions& options = {}) const;

    // Downloads committed file into a .part temp file with replica failover,
    // verifies chunk SHA-256 and whole-file SHA-512, and atomically renames
    // into local_out_path. Unlinks the temp file on any failure.
    DownloadSummary download_file(const std::string& remote_name,
                                  const std::string& local_out_path) const;

    // Fetches metadata and replica locations for remote_name, or nullopt.
    std::optional<dfg::protocol::MetadataResponse>
    get_metadata(const std::string& remote_name) const;

    // Queries upload state and accepted chunk counts for file_hash, or nullopt.
    std::optional<dfg::protocol::UploadStatusResponse>
    get_upload_status(const dfg::protocol::Sha512Digest& file_hash) const;

    // Lists up to limit committed files starting after cursor, or nullopt.
    std::optional<dfg::protocol::ListFilesResponse>
    list_files(uint32_t limit = 40, const std::string& cursor = {}) const;

    // Requests deletion of remote_name; returns std::nullopt on RPC error.
    std::optional<dfg::protocol::DeleteFileResponse>
    delete_file(const std::string& remote_name) const;

private:
    std::string head_host_;
    uint16_t head_port_;
    int io_timeout_ms_;
};

} // namespace dfg::client

namespace client {

// Connects to host:port and returns a raw fd owned by caller, or -1 on error.
int connect_to(const std::string& host, int port);

// Uploads file under its basename; returns 0 on success or -1 on failure.
int file_upload(const std::string& file, const std::string& server_ip,
                int port);

// Downloads remote_name to the same local path; 0 on success, -1 on failure.
int file_download(const std::string& remote_name, const std::string& server_ip,
                  int port);

// Sends PING to host:port and logs the outcome to stdout/stderr.
void ping(const std::string& host, int port);

} // namespace client
