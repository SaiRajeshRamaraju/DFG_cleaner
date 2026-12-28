#include "client_config.hpp"

#include "../utils/config.hpp"

#include <filesystem>
#include <stdexcept>
#include <string>

namespace dfg::client {
namespace {

ClientAction parse_action(const std::string& action) {
    if (action == "ping") return ClientAction::Ping;
    if (action == "list") return ClientAction::List;
    if (action == "upload") return ClientAction::Upload;
    if (action == "download") return ClientAction::Download;
    if (action == "status") return ClientAction::Status;
    if (action == "delete") return ClientAction::Delete;
    throw std::invalid_argument(
        "unknown action: " + action + " (expected ping, upload, download, list, status, delete)");
}

} // namespace

ClientConfig parse_client_config(const dfg::config::JsonValue& root) {
    if (!root.is_object()) {
        throw std::invalid_argument("client config root must be a JSON object");
    }

    ClientConfig cfg;
    cfg.host = dfg::config::cfg_required_string(root, "host");
    cfg.port = dfg::config::cfg_port(root, "port", /*allow_zero=*/false);
    cfg.action = parse_action(dfg::config::cfg_required_string(root, "action"));
    cfg.io_timeout_ms = dfg::config::cfg_int(root, "io_timeout_ms", 30000);
    cfg.verify_timeout_ms = dfg::config::cfg_int(root, "verify_timeout_ms", 60000);

    switch (cfg.action) {
        case ClientAction::Ping:
            return cfg;
        case ClientAction::List:
            cfg.limit = dfg::config::cfg_u32(root, "limit", 40);
            cfg.cursor = dfg::config::cfg_string(root, "cursor", "");
            return cfg;
        case ClientAction::Upload: {
            cfg.file = dfg::config::cfg_required_string(root, "file");
            cfg.remote_name = dfg::config::cfg_string(root, "name", "");
            if (cfg.remote_name.empty()) {
                cfg.remote_name = std::filesystem::path(cfg.file).filename().string();
            }
            const int pool = dfg::config::cfg_int(root, "pool_size", 0);
            cfg.pool_size = static_cast<std::size_t>(pool > 0 ? pool : 0);
            return cfg;
        }
        case ClientAction::Download:
            cfg.file = dfg::config::cfg_required_string(root, "file");
            cfg.out_path = dfg::config::cfg_string(root, "out", "");
            if (cfg.out_path.empty()) {
                cfg.out_path = cfg.file;
            }
            return cfg;
        case ClientAction::Status: {
            cfg.file = dfg::config::cfg_required_string(root, "file");
            const auto hash = dfg::crypto::hex_to_sha512(cfg.file);
            if (!hash.has_value()) {
                throw std::invalid_argument(
                    "'file' must be a valid 128-char hex SHA-512 digest for status");
            }
            cfg.status_hash = *hash;
            return cfg;
        }
        case ClientAction::Delete:
            cfg.file = dfg::config::cfg_required_string(root, "file");
            return cfg;
    }

    throw std::invalid_argument("unsupported client action");
}

ClientConfig load_client_config(const std::string& path) {
    return parse_client_config(dfg::config::load_json_config(path));
}

} // namespace dfg::client
