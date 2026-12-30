#pragma once

#include "utils/config/json.hpp"
#include "server/head_server/head_server.hpp"
#include "server/head_server/metadata/metadata_types.hpp"

#include <string>
#include <vector>

namespace dfg::head_server {

struct HeadAppConfig {
    HeadServerConfig server;
    std::vector<dfg::metadata::NodeEndpoint> initial_chunk_servers;
};

[[nodiscard]] HeadAppConfig
parse_head_config(const dfg::config::JsonValue& root);
[[nodiscard]] HeadAppConfig load_head_config(const std::string& path);

} // namespace dfg::head_server
