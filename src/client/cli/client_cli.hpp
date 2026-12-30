#pragma once

#include "client/cli/client_config.hpp"

#include <string>
#include <string_view>

namespace dfg::client {

// Result of parsing dfg-client CLI flags and config defaults.
struct ClientCliResult {
    bool show_help = false;
    bool show_version = false;
    ClientConfig config;
};

// Returns the formatted CLI usage string for dfg-client.
[[nodiscard]] std::string client_usage();

// Parses argc/argv into ClientCliResult, loading defaults from
// default_config_path (or the CLI config override). Throws on invalid flags,
// missing arguments, or config errors.
[[nodiscard]] ClientCliResult
parse_client_cli(int argc, char* const* argv,
                 std::string_view default_config_path = "config/client.json");

} // namespace dfg::client
