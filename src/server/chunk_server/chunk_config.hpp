#pragma once

#include "utils/config/json.hpp"
#include "server/chunk_server/chunk_server.hpp"

#include <string>

namespace dfg::cluster_server {

// Top-level configuration pairing chunk storage path with server settings.
struct ChunkAppConfig {
    std::string storage_dir = "/var/dfg/chunks";
    ChunkServerConfig server;
};

// Parses and validates a JSON object into ChunkAppConfig.
// Throws std::invalid_argument if root is not an object or any field is
// missing required bounds (positive counts/timeouts, valid max_chunk_size,
// and heartbeat_max_backoff_ms >= heartbeat_interval_ms).
[[nodiscard]] ChunkAppConfig
parse_chunk_config(const dfg::config::JsonValue& root);

// Loads JSON from path and parses it via parse_chunk_config().
// Throws on file I/O, JSON syntax, or validation errors.
[[nodiscard]] ChunkAppConfig load_chunk_config(const std::string& path);

} // namespace dfg::cluster_server
