#include "../../utils/config.hpp"
#include "../include/server_lifecycle.hpp"
#include "chunk_server.hpp"

#include <cstdlib>
#include <string>

// Data-plane entrypoint (dfg-chunk-server).
// Reads settings from argv[1] or config/chunk_server.json.
// Put shared startup, signal, and logging helpers in server/include/server_lifecycle.hpp
// (never pull dfg_metadata / dfg_control_plane headers into this binary).

int main(int argc, char** argv) {
    dfg::server_common::install_signal_handlers();

    try {
        const std::string cfg_path = dfg::config::resolve_config_path(argc, argv, "config/chunk_server.json");
        const auto root = dfg::config::load_json_config(cfg_path);

        const std::string storage_dir = dfg::config::cfg_string(root, "storage_dir", "/var/dfg/chunks");
        dfg::storage::FileChunkStore store(storage_dir);

        dfg::cluster_server::ChunkServerConfig cfg;
        cfg.bind_host = dfg::config::cfg_string(root, "host", "0.0.0.0");
        cfg.port = dfg::server_common::validate_port(dfg::config::cfg_required_int(root, "port"));
        cfg.node_id = dfg::config::cfg_string(root, "node_id", "");
        cfg.advertise_host = dfg::config::cfg_string(root, "advertise_host", "127.0.0.1");
        cfg.head_endpoint = dfg::config::cfg_string(root, "head_endpoint", "");
        cfg.worker_threads = static_cast<std::size_t>(dfg::config::cfg_u64(root, "worker_threads", 8));
        cfg.max_pending_connections = static_cast<std::size_t>(dfg::config::cfg_u64(root, "max_pending_connections", 128));
        cfg.max_chunk_size = dfg::config::cfg_u64(root, "max_chunk_size", dfg::protocol::MAX_CHUNK_PAYLOAD_LEN);
        cfg.io_timeout_ms = dfg::config::cfg_int(root, "io_timeout_ms", 30000);

        dfg::cluster_server::ChunkServer server(cfg, store);
        server.start();
        dfg::server_common::log_info("ChunkServer", "config=" + cfg_path + " listening on " +
                                     cfg.bind_host + ":" + std::to_string(server.port()) +
                                     " storage=" + storage_dir);
        dfg::server_common::wait_until_signal(server);
        return EXIT_SUCCESS;
    } catch (const std::exception& e) {
        dfg::server_common::log_error("ChunkServer", e.what());
        return EXIT_FAILURE;
    }
}
