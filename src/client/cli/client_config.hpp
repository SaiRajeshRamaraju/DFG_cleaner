#pragma once

#include "utils/config/json.hpp"
#include "utils/crypto/sha256.hpp"

#include <cstddef>
#include <cstdint>
#include <string>

namespace dfg::client {

// Supported dfg-client CLI operations.
enum class ClientAction {
    Ping,
    List,
    Upload,
    Download,
    Status,
    Delete,
};

// Optional default settings loaded from config/client.json.
struct ClientDefaults {
    std::string host;
    uint16_t port = 0;
    int io_timeout_ms = 30000;
    int verify_timeout_ms = 60000;
    std::size_t pool_size = 0;
    uint32_t limit = 40;
};

// Resolved runtime connection settings and per-action CLI arguments.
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

// Parses and validates a JSON object into ClientDefaults.
// Throws std::invalid_argument if root is not an object, port is invalid
// (0 disallowed), or timeouts are non-positive. Non-positive pool_size maps
// to 0.
[[nodiscard]] ClientDefaults
parse_client_defaults(const dfg::config::JsonValue& root);

// Loads JSON from path and parses it via parse_client_defaults().
// Throws on file I/O, JSON syntax, or validation errors.
[[nodiscard]] ClientDefaults load_client_defaults(const std::string& path);

} // namespace dfg::client
