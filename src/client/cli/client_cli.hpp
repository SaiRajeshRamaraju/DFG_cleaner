#pragma once

#include "client/cli/client_config.hpp"

#include <string>
#include <string_view>

namespace dfg::client {

struct ClientCliResult {
    bool show_help = false;
    bool show_version = false;
    ClientConfig config;
};

[[nodiscard]] std::string client_usage();

[[nodiscard]] ClientCliResult
parse_client_cli(int argc, char* const* argv,
                 std::string_view default_config_path = "config/client.json");

} // namespace dfg::client
