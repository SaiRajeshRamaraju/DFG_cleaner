#include "server/chunk_server/chunk_config.hpp"

#include "network/rpc/rpc_types.hpp"
#include "utils/config/config.hpp"

#include <limits>
#include <stdexcept>

namespace dfg::cluster_server {

ChunkAppConfig parse_chunk_config(const dfg::config::JsonValue& root) {
    if (!root.is_object()) {
        throw std::invalid_argument(
            "chunk server config root must be a JSON object");
    }

    ChunkAppConfig app_cfg;
    app_cfg.storage_dir =
        dfg::config::cfg_string(root, "storage_dir", "/var/dfg/chunks");

    ChunkServerConfig& cfg = app_cfg.server;
    cfg.bind_host = dfg::config::cfg_string(root, "host", "0.0.0.0");
    cfg.port = dfg::config::cfg_port(root, "port", /*allow_zero=*/true);
    cfg.node_id = dfg::config::cfg_string(root, "node_id", "");
    cfg.advertise_host =
        dfg::config::cfg_string(root, "advertise_host", "127.0.0.1");
    cfg.head_endpoint = dfg::config::cfg_string(root, "head_endpoint", "");
    cfg.worker_threads = static_cast<std::size_t>(
        dfg::config::cfg_u64(root, "worker_threads", 8));
    if (cfg.worker_threads == 0) {
        throw std::invalid_argument("worker_threads must be positive");
    }
    cfg.max_pending_connections = static_cast<std::size_t>(
        dfg::config::cfg_u64(root, "max_pending_connections", 128));
    if (cfg.max_pending_connections == 0) {
        throw std::invalid_argument("max_pending_connections must be positive");
    }
    cfg.max_chunk_size = dfg::config::cfg_u64(
        root, "max_chunk_size", dfg::protocol::MAX_CHUNK_PAYLOAD_LEN);
    if (cfg.max_chunk_size == 0 ||
        cfg.max_chunk_size > std::numeric_limits<uint64_t>::max() -
                                 dfg::protocol::CHUNK_REPLICATION_PREFIX_SIZE) {
        throw std::invalid_argument("max_chunk_size out of valid range");
    }
    cfg.io_timeout_ms = dfg::config::cfg_int(root, "io_timeout_ms", 30000);
    if (cfg.io_timeout_ms <= 0) {
        throw std::invalid_argument("io_timeout_ms must be positive");
    }
    cfg.heartbeat_enabled =
        dfg::config::cfg_bool(root, "heartbeat_enabled", true);
    cfg.heartbeat_interval_ms =
        dfg::config::cfg_int(root, "heartbeat_interval_ms", 3000);
    cfg.heartbeat_timeout_ms =
        dfg::config::cfg_int(root, "heartbeat_timeout_ms", 2000);
    cfg.heartbeat_max_backoff_ms =
        dfg::config::cfg_int(root, "heartbeat_max_backoff_ms", 15000);
    if (cfg.heartbeat_interval_ms <= 0 || cfg.heartbeat_timeout_ms <= 0 ||
        cfg.heartbeat_max_backoff_ms < cfg.heartbeat_interval_ms) {
        throw std::invalid_argument(
            "heartbeat_interval_ms/heartbeat_timeout_ms must be positive and "
            "heartbeat_max_backoff_ms >= heartbeat_interval_ms");
    }

    return app_cfg;
}

ChunkAppConfig load_chunk_config(const std::string& path) {
    return parse_chunk_config(dfg::config::load_json_config(path));
}

} // namespace dfg::cluster_server
