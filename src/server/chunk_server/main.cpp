#include "network/rpc/rpc_types.hpp"
#include "utils/config/config.hpp"
#include "utils/version.hpp"
#include "server/include/server_lifecycle.hpp"
#include "server/chunk_server/chunk_config.hpp"
#include "server/chunk_server/chunk_server.hpp"

#include <cstdlib>
#include <iostream>
#include <string>

// Data-plane entrypoint (dfg-chunk-server).
// Reads settings from argv[1] or config/chunk_server.json via chunk_config.hpp.
// Put shared startup, signal, and logging helpers in
// server/include/server_lifecycle.hpp (never pull dfg_metadata /
// dfg_control_plane headers into this binary).

// Loads config (argv[1] or config/chunk_server.json), runs ChunkServer until
// signaled, and returns EXIT_SUCCESS or EXIT_FAILURE. Supports --version.
int main(int argc, char** argv) {
    if (dfg::server_common::is_version_flag(argc, argv)) {
        std::cout << dfg::version::format_component_version(
                         "dfg-chunk-server", dfg::version::CHUNK_SERVER_VERSION,
                         dfg::protocol::DFG_PROTOCOL_VERSION)
                  << "\n";
        return EXIT_SUCCESS;
    }

    dfg::server_common::install_signal_handlers();

    try {
        const std::string cfg_path = dfg::config::resolve_config_path(
            argc, argv, "config/chunk_server.json");
        const dfg::cluster_server::ChunkAppConfig app_cfg =
            dfg::cluster_server::load_chunk_config(cfg_path);

        dfg::storage::FileChunkStore store(app_cfg.storage_dir);
        dfg::cluster_server::ChunkServer server(app_cfg.server, store);
        server.start();
        dfg::server_common::log_info(
            "ChunkServer",
            "version=" + std::string(dfg::version::CHUNK_SERVER_VERSION) +
                " protocol=v" +
                std::to_string(dfg::protocol::DFG_PROTOCOL_VERSION) +
                " config=" + cfg_path + " listening on " +
                app_cfg.server.bind_host + ":" + std::to_string(server.port()) +
                " storage=" + app_cfg.storage_dir);
        dfg::server_common::wait_until_signal(server);
        return EXIT_SUCCESS;
    } catch (const std::exception& e) {
        dfg::server_common::log_error("ChunkServer", e.what());
        return EXIT_FAILURE;
    }
}
