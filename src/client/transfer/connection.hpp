#pragma once

#include "network/rpc/rpc.hpp"

#include <cstddef>
#include <cstdint>
#include <optional>
#include <string>

namespace dfg::client {

struct UploadOptions {
    // 0 = fetch server-owned parameters via GET_SERVER_CONFIG before hashing.
    uint64_t chunk_size_bytes = 0;
    std::size_t pool_size = 0;
    uint32_t manifest_batch_size = 0;
    int io_timeout_ms = 30000;
    int verify_timeout_ms = 60000;
};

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

struct DownloadSummary {
    bool ok = false;
    uint64_t file_size_bytes = 0;
    dfg::protocol::Sha512Digest file_hash{};
    std::string error_message;
};

class DfgClient {
public:
    DfgClient(std::string head_host, uint16_t head_port,
              int io_timeout_ms = 30000);

    bool ping() const;

    std::optional<dfg::protocol::ServerConfigResponse>
    get_server_config(uint64_t file_size_bytes = 0) const;

    UploadSummary upload_file(const std::string& local_path,
                              const std::string& remote_name,
                              const UploadOptions& options = {}) const;

    DownloadSummary download_file(const std::string& remote_name,
                                  const std::string& local_out_path) const;

    std::optional<dfg::protocol::MetadataResponse>
    get_metadata(const std::string& remote_name) const;

    std::optional<dfg::protocol::UploadStatusResponse>
    get_upload_status(const dfg::protocol::Sha512Digest& file_hash) const;

    std::optional<dfg::protocol::ListFilesResponse>
    list_files(uint32_t limit = 40, const std::string& cursor = {}) const;

    std::optional<dfg::protocol::DeleteFileResponse>
    delete_file(const std::string& remote_name) const;

private:
    std::string head_host_;
    uint16_t head_port_;
    int io_timeout_ms_;
};

} // namespace dfg::client

namespace client {

int connect_to(const std::string& host, int port);
int file_upload(const std::string& file, const std::string& server_ip,
                int port);
int file_download(const std::string& remote_name, const std::string& server_ip,
                  int port);
void ping(const std::string& host, int port);

} // namespace client
