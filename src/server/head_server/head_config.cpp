#include "server/head_server/head_config.hpp"

#include "network/rpc/rpc_types.hpp"
#include "network/transport/socket.hpp"
#include "utils/config/config.hpp"

#include <chrono>
#include <limits>
#include <stdexcept>
#include <string>
#include <vector>

namespace dfg::head_server {
namespace {

// Parses optional chunk_servers entries (objects or "[id=]host:port"
// strings). Empty node_id defaults to "host:port". Throws
// std::invalid_argument on malformed entries or port 0.
std::vector<dfg::metadata::NodeEndpoint>
parse_initial_chunk_servers(const dfg::config::JsonValue& root) {
    std::vector<dfg::metadata::NodeEndpoint> servers;
    const auto* list = dfg::config::cfg_array(root, "chunk_servers");
    if (!list)
        return servers;

    servers.reserve(list->as_array().size());
    for (const auto& entry : list->as_array()) {
        std::string node_id;
        std::string host;
        uint16_t port = 0;

        if (entry.is_object()) {
            node_id = dfg::config::cfg_string(entry, "node_id", "");
            host = dfg::config::cfg_required_string(entry, "host");
            port = dfg::config::cfg_port(entry, "port", /*allow_zero=*/false);
        } else if (entry.is_string()) {
            const std::string& raw = entry.as_string();
            const auto eq = raw.find('=');
            node_id = (eq == std::string::npos) ? "" : raw.substr(0, eq);
            const std::string ep =
                (eq == std::string::npos) ? raw : raw.substr(eq + 1);
            const auto parsed = dfg::net::parse_host_port(ep);
            if (!parsed.has_value() || parsed->second == 0) {
                throw std::invalid_argument("invalid chunk_servers entry: " +
                                            raw);
            }
            host = parsed->first;
            port = parsed->second;
        } else {
            throw std::invalid_argument("chunk_servers entries must be objects "
                                        "or '[id=]host:port' strings");
        }

        if (node_id.empty()) {
            node_id = host + ":" + std::to_string(port);
        }
        servers.push_back({std::move(node_id), std::move(host), port});
    }
    return servers;
}

} // namespace

HeadAppConfig parse_head_config(const dfg::config::JsonValue& root) {
    if (!root.is_object()) {
        throw std::invalid_argument(
            "head server config root must be a JSON object");
    }

    HeadAppConfig app_cfg;
    // TODO(redis): Parse root["redis"] here once RedisMetadataStore is wired.
    app_cfg.initial_chunk_servers = parse_initial_chunk_servers(root);

    HeadServerConfig& cfg = app_cfg.server;
    cfg.bind_host = dfg::config::cfg_string(root, "host", "0.0.0.0");
    cfg.port = dfg::config::cfg_port(root, "port", /*allow_zero=*/true);
    const auto node_id = dfg::config::cfg_string(root, "node_id", "");
    cfg.head_id =
        node_id.empty() ? ("head-" + std::to_string(cfg.port)) : node_id;

    const int rf = dfg::config::cfg_int(root, "replication_factor", 1);
    if (rf <= 0) {
        throw std::invalid_argument("replication_factor must be positive");
    }
    cfg.replication_factor = static_cast<std::size_t>(rf);

    cfg.max_chunk_size = dfg::config::cfg_u64(
        root, "max_chunk_size", dfg::protocol::MAX_CHUNK_PAYLOAD_LEN);
    if (cfg.max_chunk_size == 0 ||
        cfg.max_chunk_size > std::numeric_limits<uint64_t>::max() -
                                 dfg::protocol::CHUNK_REPLICATION_PREFIX_SIZE) {
        throw std::invalid_argument("max_chunk_size out of valid range");
    }
    cfg.chunk_size_bytes = dfg::config::cfg_u64(root, "chunk_size_override", 0);
    if (cfg.chunk_size_bytes > cfg.max_chunk_size) {
        throw std::invalid_argument(
            "chunk_size_override exceeds max_chunk_size");
    }
    cfg.small_chunk_size = dfg::config::cfg_u64(
        root, "small_chunk_size", dfg::protocol::SMALL_CHUNK_SIZE);
    cfg.large_chunk_size = dfg::config::cfg_u64(
        root, "large_chunk_size", dfg::protocol::LARGE_CHUNK_SIZE);
    if (cfg.small_chunk_size == 0 || cfg.large_chunk_size == 0 ||
        cfg.small_chunk_size > cfg.max_chunk_size ||
        cfg.large_chunk_size > cfg.max_chunk_size) {
        throw std::invalid_argument(
            "small_chunk_size/large_chunk_size must be in 1..max_chunk_size");
    }
    cfg.large_file_threshold = dfg::config::cfg_u64(
        root, "large_file_threshold", dfg::protocol::LARGE_FILE_THRESHOLD);
    cfg.manifest_batch_size =
        dfg::config::cfg_u32(root, "manifest_batch_size",
                             dfg::protocol::DEFAULT_MANIFEST_BATCH_SIZE);
    if (cfg.manifest_batch_size == 0) {
        throw std::invalid_argument("manifest_batch_size must be positive");
    }
    cfg.max_parallel_connections =
        dfg::config::cfg_u32(root, "max_parallel_connections", 4);
    if (cfg.max_parallel_connections == 0) {
        throw std::invalid_argument(
            "max_parallel_connections must be positive");
    }
    cfg.upload_workers = static_cast<std::size_t>(
        dfg::config::cfg_u64(root, "upload_workers", 4));
    cfg.verify_workers = static_cast<std::size_t>(
        dfg::config::cfg_u64(root, "verify_workers", 2));
    cfg.max_upload_queue = static_cast<std::size_t>(
        dfg::config::cfg_u64(root, "max_upload_queue", 64));
    cfg.max_verify_queue = static_cast<std::size_t>(
        dfg::config::cfg_u64(root, "max_verify_queue", 64));
    if (cfg.upload_workers == 0 || cfg.verify_workers == 0 ||
        cfg.max_upload_queue == 0 || cfg.max_verify_queue == 0) {
        throw std::invalid_argument(
            "worker counts and queue limits must be positive");
    }
    cfg.io_timeout_ms = dfg::config::cfg_int(root, "io_timeout_ms", 30000);
    if (cfg.io_timeout_ms <= 0) {
        throw std::invalid_argument("io_timeout_ms must be positive");
    }
    const uint64_t lease_sec =
        dfg::config::cfg_u64(root, "verification_lease_sec", 300);
    if (lease_sec == 0) {
        throw std::invalid_argument("verification_lease_sec must be positive");
    }
    cfg.verification_lease = std::chrono::seconds(lease_sec);
    cfg.heartbeat_interval_ms =
        dfg::config::cfg_u32(root, "heartbeat_interval_ms", 3000);
    if (cfg.heartbeat_interval_ms == 0) {
        throw std::invalid_argument("heartbeat_interval_ms must be positive");
    }
    const uint32_t hb_timeout_ms =
        dfg::config::cfg_u32(root, "node_heartbeat_timeout_ms", 10000);
    if (hb_timeout_ms != 0 && hb_timeout_ms < cfg.heartbeat_interval_ms) {
        throw std::invalid_argument(
            "node_heartbeat_timeout_ms must be 0 or >= heartbeat_interval_ms");
    }
    cfg.node_heartbeat_timeout = std::chrono::milliseconds(hb_timeout_ms);

    return app_cfg;
}

HeadAppConfig load_head_config(const std::string& path) {
    return parse_head_config(dfg::config::load_json_config(path));
}

} // namespace dfg::head_server
