#include "client/cli/client_config.hpp"

#include "utils/config/config.hpp"

#include <stdexcept>
#include <string>

namespace dfg::client {

ClientDefaults parse_client_defaults(const dfg::config::JsonValue& root) {
    if (!root.is_object()) {
        throw std::invalid_argument("client config root must be a JSON object");
    }

    ClientDefaults d;
    d.host = dfg::config::cfg_string(root, "host", "");
    if (const auto* port_val = root.find("port");
        port_val && !port_val->is_null()) {
        d.port = dfg::config::cfg_port(root, "port", /*allow_zero=*/false);
    }

    d.io_timeout_ms = dfg::config::cfg_int(root, "io_timeout_ms", 30000);
    if (d.io_timeout_ms <= 0) {
        throw std::invalid_argument(
            "config key 'io_timeout_ms' must be positive");
    }

    d.verify_timeout_ms =
        dfg::config::cfg_int(root, "verify_timeout_ms", 60000);
    if (d.verify_timeout_ms <= 0) {
        throw std::invalid_argument(
            "config key 'verify_timeout_ms' must be positive");
    }

    const int pool = dfg::config::cfg_int(root, "pool_size", 0);
    d.pool_size = static_cast<std::size_t>(pool > 0 ? pool : 0);
    d.limit = dfg::config::cfg_u32(root, "limit", 40);
    return d;
}

ClientDefaults load_client_defaults(const std::string& path) {
    return parse_client_defaults(dfg::config::load_json_config(path));
}

} // namespace dfg::client
