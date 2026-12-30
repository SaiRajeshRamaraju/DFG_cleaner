#pragma once

#include "utils/config/json.hpp"
#include "utils/crypto/sha256.hpp"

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

struct ClientDefaults {
    std::string host;
    uint16_t port = 0;
    int io_timeout_ms = 30000;
    int verify_timeout_ms = 60000;
    std::size_t pool_size = 0;
    uint32_t limit = 40;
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

[[nodiscard]] ClientDefaults
parse_client_defaults(const dfg::config::JsonValue& root);
[[nodiscard]] ClientDefaults load_client_defaults(const std::string& path);

} // namespace dfg::client
