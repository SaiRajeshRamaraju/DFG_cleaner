#include "../../network/socket.hpp"
#include "../../utils/config.hpp"
#include "../include/server_lifecycle.hpp"
#include "head_server.hpp"
#include "in_memory_metadata_store.hpp"

#include <chrono>
#include <cstdlib>
#include <string>

// Control-plane entrypoint (dfg-head-server).
// Reads settings from argv[1] or config/head_server.json.
// Put shared startup, signal, and logging helpers in server/include/server_lifecycle.hpp
// (never pull dfg_storage / dfg_data_plane headers into this binary).

namespace {

void register_initial_chunk_servers(dfg::metadata::IMetadataStore& store,
                                    const dfg::config::JsonValue& root) {
    const auto* list = dfg::config::cfg_array(root, "chunk_servers");
    if (!list) return;

    for (const auto& entry : list->as_array()) {
        std::string node_id;
        std::string host;
        uint16_t port = 0;

        if (entry.is_object()) {
            node_id = dfg::config::cfg_string(entry, "node_id", "");
            host = dfg::config::cfg_required_string(entry, "host");
            port = dfg::server_common::validate_port(dfg::config::cfg_required_int(entry, "port"));
        } else if (entry.is_string()) {
            const std::string& raw = entry.as_string();
            const auto eq = raw.find('=');
            node_id = (eq == std::string::npos) ? "" : raw.substr(0, eq);
            const std::string ep = (eq == std::string::npos) ? raw : raw.substr(eq + 1);
            const auto parsed = dfg::net::parse_host_port(ep);
            if (!parsed.has_value()) throw std::invalid_argument("invalid chunk_servers entry: " + raw);
            host = parsed->first;
            port = parsed->second;
        } else {
            throw std::invalid_argument("chunk_servers entries must be objects or '[id=]host:port' strings");
        }

        if (node_id.empty()) node_id = host + ":" + std::to_string(port);
        store.register_chunk_server({node_id, host, port});
        dfg::server_common::log_info("HeadServer", "registered chunk server " + node_id +
                                     " (" + host + ":" + std::to_string(port) + ")");
    }
}

} // namespace

int main(int argc, char** argv) {
    dfg::server_common::install_signal_handlers();

    try {
        const std::string cfg_path = dfg::config::resolve_config_path(argc, argv, "config/head_server.json");
        const auto root = dfg::config::load_json_config(cfg_path);

        // TODO(redis): Swap InMemoryMetadataStore for RedisMetadataStore once root["redis"] is wired.
        dfg::metadata::InMemoryMetadataStore metadata;
        register_initial_chunk_servers(metadata, root);

        dfg::head_server::HeadServerConfig cfg;
        cfg.bind_host = dfg::config::cfg_string(root, "host", "0.0.0.0");
        cfg.port = dfg::server_common::validate_port(dfg::config::cfg_required_int(root, "port"));
        const auto node_id = dfg::config::cfg_string(root, "node_id", "");
        cfg.head_id = node_id.empty() ? ("head-" + std::to_string(cfg.port)) : node_id;

        const int rf = dfg::config::cfg_int(root, "replication_factor", 1);
        if (rf <= 0) throw std::invalid_argument("replication_factor must be positive");
        cfg.replication_factor = static_cast<std::size_t>(rf);

        cfg.max_chunk_size = dfg::config::cfg_u64(root, "max_chunk_size", dfg::protocol::MAX_CHUNK_PAYLOAD_LEN);
        cfg.chunk_size_bytes = dfg::config::cfg_u64(root, "chunk_size_override", 0);
        if (cfg.chunk_size_bytes > cfg.max_chunk_size) {
            throw std::invalid_argument("chunk_size_override exceeds max_chunk_size");
        }
        cfg.small_chunk_size = dfg::config::cfg_u64(root, "small_chunk_size", dfg::protocol::SMALL_CHUNK_SIZE);
        cfg.large_chunk_size = dfg::config::cfg_u64(root, "large_chunk_size", dfg::protocol::LARGE_CHUNK_SIZE);
        cfg.large_file_threshold = dfg::config::cfg_u64(root, "large_file_threshold", dfg::protocol::LARGE_FILE_THRESHOLD);
        cfg.manifest_batch_size = dfg::config::cfg_u32(root, "manifest_batch_size", dfg::protocol::DEFAULT_MANIFEST_BATCH_SIZE);
        cfg.max_parallel_connections = dfg::config::cfg_u32(root, "max_parallel_connections", 4);
        cfg.upload_workers = static_cast<std::size_t>(dfg::config::cfg_u64(root, "upload_workers", 4));
        cfg.verify_workers = static_cast<std::size_t>(dfg::config::cfg_u64(root, "verify_workers", 2));
        cfg.max_upload_queue = static_cast<std::size_t>(dfg::config::cfg_u64(root, "max_upload_queue", 64));
        cfg.max_verify_queue = static_cast<std::size_t>(dfg::config::cfg_u64(root, "max_verify_queue", 64));
        cfg.io_timeout_ms = dfg::config::cfg_int(root, "io_timeout_ms", 30000);
        cfg.verification_lease = std::chrono::seconds(dfg::config::cfg_u64(root, "verification_lease_sec", 300));

        dfg::head_server::HeadServer server(cfg, metadata);
        server.start();
        const std::string chunk_policy = (cfg.chunk_size_bytes == 0)
            ? ("auto(" + std::to_string(cfg.small_chunk_size) + "/" + std::to_string(cfg.large_chunk_size) + ")")
            : ("fixed(" + std::to_string(cfg.chunk_size_bytes) + ")");
        dfg::server_common::log_info("HeadServer", "config=" + cfg_path + " listening on " + cfg.bind_host +
                                     ":" + std::to_string(server.port()) + " (id=" + cfg.head_id +
                                     ", rf=" + std::to_string(rf) + ", chunk_size=" + chunk_policy + ")");
        dfg::server_common::wait_until_signal(server);
        return EXIT_SUCCESS;
    } catch (const std::exception& e) {
        dfg::server_common::log_error("HeadServer", e.what());
        return EXIT_FAILURE;
    }
}
