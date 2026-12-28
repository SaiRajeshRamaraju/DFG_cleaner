#include "chunk_config.hpp"

#include "../../utils/config.hpp"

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
    cfg.max_pending_connections = static_cast<std::size_t>(
        dfg::config::cfg_u64(root, "max_pending_connections", 128));
    cfg.max_chunk_size = dfg::config::cfg_u64(
        root, "max_chunk_size", dfg::protocol::MAX_CHUNK_PAYLOAD_LEN);
    cfg.io_timeout_ms = dfg::config::cfg_int(root, "io_timeout_ms", 30000);

    return app_cfg;
}

ChunkAppConfig load_chunk_config(const std::string& path) {
    return parse_chunk_config(dfg::config::load_json_config(path));
}

} // namespace dfg::cluster_server
