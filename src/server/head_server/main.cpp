#include "network/rpc/rpc_types.hpp"
#include "utils/config/config.hpp"
#include "utils/version.hpp"
#include "server/include/server_lifecycle.hpp"
#include "server/head_server/head_config.hpp"
#include "server/head_server/head_server.hpp"
#include "server/head_server/metadata/in_memory_metadata_store.hpp"

#include <cstdlib>
#include <iostream>
#include <string>

// Control-plane entrypoint (dfg-head-server).
// Reads settings from argv[1] or config/head_server.json via head_config.hpp.
// Put shared startup, signal, and logging helpers in
// server/include/server_lifecycle.hpp (never pull dfg_storage / dfg_data_plane
// headers into this binary).

// Handles --version/-v, installs signal handlers, loads JSON config,
// registers initial chunk servers in InMemoryMetadataStore, starts
// HeadServer, and waits for shutdown. Returns EXIT_FAILURE on errors.
int main(int argc, char** argv) {
    if (dfg::server_common::is_version_flag(argc, argv)) {
        std::cout << dfg::version::format_component_version(
                         "dfg-head-server", dfg::version::HEAD_SERVER_VERSION,
                         dfg::protocol::DFG_PROTOCOL_VERSION)
                  << "\n";
        return EXIT_SUCCESS;
    }

    dfg::server_common::install_signal_handlers();

    try {
        const std::string cfg_path = dfg::config::resolve_config_path(
            argc, argv, "config/head_server.json");
        const dfg::head_server::HeadAppConfig app_cfg =
            dfg::head_server::load_head_config(cfg_path);

        // TODO(redis): Swap InMemoryMetadataStore for RedisMetadataStore once
        // Redis config is wired.
        dfg::metadata::InMemoryMetadataStore metadata;
        for (const auto& node : app_cfg.initial_chunk_servers) {
            metadata.register_chunk_server(node);
            dfg::server_common::log_info(
                "HeadServer", "registered chunk server " + node.node_id + " (" +
                                  node.host + ":" + std::to_string(node.port) +
                                  ")");
        }

        const auto& cfg = app_cfg.server;
        dfg::head_server::HeadServer server(cfg, metadata);
        server.start();
        const std::string chunk_policy =
            (cfg.chunk_size_bytes == 0)
                ? ("auto(" + std::to_string(cfg.small_chunk_size) + "/" +
                   std::to_string(cfg.large_chunk_size) + ")")
                : ("fixed(" + std::to_string(cfg.chunk_size_bytes) + ")");
        dfg::server_common::log_info(
            "HeadServer",
            "version=" + std::string(dfg::version::HEAD_SERVER_VERSION) +
                " protocol=v" +
                std::to_string(dfg::protocol::DFG_PROTOCOL_VERSION) +
                " config=" + cfg_path + " listening on " + cfg.bind_host + ":" +
                std::to_string(server.port()) + " (id=" + cfg.head_id +
                ", rf=" + std::to_string(cfg.replication_factor) +
                ", chunk_size=" + chunk_policy + ")");
        dfg::server_common::wait_until_signal(server);
        return EXIT_SUCCESS;
    } catch (const std::exception& e) {
        dfg::server_common::log_error("HeadServer", e.what());
        return EXIT_FAILURE;
    }
}
