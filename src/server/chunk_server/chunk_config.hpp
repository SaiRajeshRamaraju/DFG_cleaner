#pragma once

#include "utils/config/json.hpp"
#include "server/chunk_server/chunk_server.hpp"

#include <string>

namespace dfg::cluster_server {

struct ChunkAppConfig {
    std::string storage_dir = "/var/dfg/chunks";
    ChunkServerConfig server;
};

[[nodiscard]] ChunkAppConfig
parse_chunk_config(const dfg::config::JsonValue& root);
[[nodiscard]] ChunkAppConfig load_chunk_config(const std::string& path);

} // namespace dfg::cluster_server
