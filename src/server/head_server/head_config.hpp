#pragma once

#include "utils/config/json.hpp"
#include "server/head_server/head_server.hpp"
#include "server/head_server/metadata/metadata_types.hpp"

#include <string>
#include <vector>

namespace dfg::head_server {

// Parsed head server settings plus bootstrap chunk-server endpoints.
struct HeadAppConfig {
    HeadServerConfig server;
    std::vector<dfg::metadata::NodeEndpoint> initial_chunk_servers;
};

// Parses and validates a head server JSON config object into HeadAppConfig.
// Throws std::invalid_argument if root is not an object or values are invalid.
[[nodiscard]] HeadAppConfig
parse_head_config(const dfg::config::JsonValue& root);
// Reads a JSON config file from path and validates it via parse_head_config.
// Throws on file/JSON errors or invalid configuration values.
[[nodiscard]] HeadAppConfig load_head_config(const std::string& path);

} // namespace dfg::head_server
