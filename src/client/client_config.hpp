#pragma once

#include "../utils/json.hpp"
#include "../utils/sha256.hpp"

#include <cstddef>
#include <cstdint>
#include <string>

namespace dfg::client {

enum class ClientAction {
    Ping,
    List,
    Upload,
    Download,
    Status,
    Delete,
};

struct ClientConfig {
    std::string host;
    uint16_t port = 0;
    ClientAction action = ClientAction::Ping;
    int io_timeout_ms = 30000;
    int verify_timeout_ms = 60000;

    // list
    uint32_t limit = 40;
    std::string cursor;

    // upload, download, status, delete
    std::string file;

    // upload
    std::string remote_name;
    std::size_t pool_size = 0;

    // download
    std::string out_path;

    // status
    dfg::crypto::Sha512Digest status_hash{};
};

[[nodiscard]] ClientConfig parse_client_config(const dfg::config::JsonValue& root);
[[nodiscard]] ClientConfig load_client_config(const std::string& path);

} // namespace dfg::client
