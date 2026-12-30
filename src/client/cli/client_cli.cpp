#include "client/cli/client_cli.hpp"

#include <charconv>
#include <cstdint>
#include <filesystem>
#include <limits>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <system_error>
#include <utility>
#include <vector>

namespace dfg::client {
namespace {

// Maps a CLI action keyword (e.g. "upload") to its ClientAction enum value.
// Throws std::invalid_argument on unrecognized names.
ClientAction parse_action(std::string_view action) {
    if (action == "ping")
        return ClientAction::Ping;
    if (action == "list")
        return ClientAction::List;
    if (action == "upload")
        return ClientAction::Upload;
    if (action == "download")
        return ClientAction::Download;
    if (action == "status")
        return ClientAction::Status;
    if (action == "delete")
        return ClientAction::Delete;
    throw std::invalid_argument(
        "unknown action '" + std::string(action) +
        "' (expected ping, list, upload, download, status, delete, version)");
}

// Returns the lowercase CLI keyword corresponding to a ClientAction value.
std::string_view action_name(ClientAction action) {
    switch (action) {
    case ClientAction::Ping:
        return "ping";
    case ClientAction::List:
        return "list";
    case ClientAction::Upload:
        return "upload";
    case ClientAction::Download:
        return "download";
    case ClientAction::Status:
        return "status";
    case ClientAction::Delete:
        return "delete";
    }
    return "unknown";
}

// Parses a base-10 non-negative integer in [0, max_value] for the named CLI
// flag. Throws std::invalid_argument on empty, non-numeric, or out-of-range
// text.
template <typename Int>
Int parse_non_negative_integer(std::string_view text, std::string_view flag,
                               Int max_value) {
    if (text.empty()) {
        throw std::invalid_argument(std::string(flag) +
                                    " requires a numeric value");
    }
    uint64_t value = 0;
    const char* begin = text.data();
    const char* end = begin + text.size();
    const auto [ptr, ec] = std::from_chars(begin, end, value);
    if (ec != std::errc{} || ptr != end) {
        throw std::invalid_argument(std::string(flag) +
                                    " must be a non-negative integer, got '" +
                                    std::string(text) + "'");
    }
    if (value > static_cast<uint64_t>(max_value)) {
        throw std::invalid_argument(
            std::string(flag) + " value out of range: " + std::string(text));
    }
    return static_cast<Int>(value);
}

// Parses a TCP port flag value in the inclusive range 1..65535.
uint16_t parse_port(std::string_view text) {
    const uint32_t port =
        parse_non_negative_integer<uint32_t>(text, "--port", 65535);
    if (port == 0) {
        throw std::invalid_argument("--port must be between 1 and 65535");
    }
    return static_cast<uint16_t>(port);
}

// Returns the inline `--flag=value` payload or consumes the next argv entry.
// Throws std::invalid_argument if no value follows the flag.
std::string_view require_value(int argc, char* const* argv, int& i,
                               std::string_view flag,
                               std::optional<std::string_view> inline_val) {
    if (inline_val.has_value()) {
        return *inline_val;
    }
    if (i + 1 >= argc) {
        throw std::invalid_argument("missing value for " + std::string(flag));
    }
    return std::string_view(argv[++i]);
}

// Intermediate result of scanning raw CLI flags and positional arguments
// before action-specific validation and config merging.
struct ParsedArgs {
    bool show_help = false;
    bool show_version = false;
    std::optional<std::string> config_path;
    std::optional<std::string> host;
    std::optional<uint16_t> port;
    std::optional<int> io_timeout_ms;
    std::optional<int> verify_timeout_ms;
    std::optional<uint32_t> limit;
    std::optional<std::string> cursor;
    std::optional<std::string> remote_name;
    std::optional<std::size_t> pool_size;
    std::optional<std::string> out_path;
    std::vector<std::string> positionals;
};

// Scans argv into structured option values and positional tokens, honoring
// `--` as the end-of-options marker and returning early on help/version flags.
ParsedArgs scan_args(int argc, char* const* argv) {
    ParsedArgs args;
    bool after_double_dash = false;

    for (int i = 1; i < argc; ++i) {
        const std::string_view tok(argv[i]);
        if (after_double_dash) {
            args.positionals.emplace_back(tok);
            continue;
        }
        if (tok == "--") {
            after_double_dash = true;
            continue;
        }
        if (tok == "-h" || tok == "--help") {
            args.show_help = true;
            return args;
        }
        if (tok == "-v" || tok == "--version") {
            args.show_version = true;
            return args;
        }

        std::string_view flag = tok;
        std::optional<std::string_view> inline_val;
        if (tok.starts_with("--")) {
            if (const std::size_t eq = tok.find('=');
                eq != std::string_view::npos) {
                flag = tok.substr(0, eq);
                inline_val = tok.substr(eq + 1);
            }
        }

        if (flag == "-c" || flag == "--config") {
            const std::string_view v =
                require_value(argc, argv, i, flag, inline_val);
            if (v.empty())
                throw std::invalid_argument("--config path cannot be empty");
            args.config_path = std::string(v);
        } else if (flag == "--host") {
            const std::string_view v =
                require_value(argc, argv, i, flag, inline_val);
            if (v.empty())
                throw std::invalid_argument("--host cannot be empty");
            args.host = std::string(v);
        } else if (flag == "-p" || flag == "--port") {
            args.port =
                parse_port(require_value(argc, argv, i, flag, inline_val));
        } else if (flag == "--io-timeout-ms") {
            args.io_timeout_ms = parse_non_negative_integer<int>(
                require_value(argc, argv, i, flag, inline_val),
                "--io-timeout-ms", std::numeric_limits<int>::max());
        } else if (flag == "--verify-timeout-ms") {
            args.verify_timeout_ms = parse_non_negative_integer<int>(
                require_value(argc, argv, i, flag, inline_val),
                "--verify-timeout-ms", std::numeric_limits<int>::max());
        } else if (flag == "--limit") {
            args.limit = parse_non_negative_integer<uint32_t>(
                require_value(argc, argv, i, flag, inline_val), "--limit",
                std::numeric_limits<uint32_t>::max());
        } else if (flag == "--cursor") {
            args.cursor =
                std::string(require_value(argc, argv, i, flag, inline_val));
        } else if (flag == "-n" || flag == "--name") {
            const std::string_view v =
                require_value(argc, argv, i, flag, inline_val);
            if (v.empty())
                throw std::invalid_argument("--name cannot be empty");
            args.remote_name = std::string(v);
        } else if (flag == "--pool-size") {
            args.pool_size =
                static_cast<std::size_t>(parse_non_negative_integer<int>(
                    require_value(argc, argv, i, flag, inline_val),
                    "--pool-size", std::numeric_limits<int>::max()));
        } else if (flag == "-o" || flag == "--out") {
            const std::string_view v =
                require_value(argc, argv, i, flag, inline_val);
            if (v.empty())
                throw std::invalid_argument("--out cannot be empty");
            args.out_path = std::string(v);
        } else if (tok.size() > 1 && tok.front() == '-') {
            throw std::invalid_argument("unknown option: " + std::string(tok));
        } else {
            args.positionals.emplace_back(tok);
        }
    }

    return args;
}

// Loads client defaults from explicit_path if given, otherwise from
// default_config_path when it exists, falling back to built-in defaults.
ClientDefaults
load_effective_defaults(const std::optional<std::string>& explicit_path,
                        std::string_view default_config_path) {
    if (explicit_path.has_value()) {
        return load_client_defaults(*explicit_path);
    }
    if (!default_config_path.empty()) {
        std::error_code ec;
        const bool exists = std::filesystem::exists(default_config_path, ec);
        if (ec) {
            throw std::runtime_error("failed to inspect default config '" +
                                     std::string(default_config_path) +
                                     "': " + ec.message());
        }
        if (exists) {
            return load_client_defaults(std::string(default_config_path));
        }
    }
    return ClientDefaults{};
}

// Throws std::invalid_argument if flags belonging to another action were
// supplied alongside the selected action.
void reject_unexpected_action_flags(ClientAction action,
                                    const ParsedArgs& args) {
    if (action != ClientAction::List &&
        (args.limit.has_value() || args.cursor.has_value())) {
        throw std::invalid_argument(
            "--limit/--cursor are only valid with 'list'");
    }
    if (action != ClientAction::Upload &&
        (args.remote_name.has_value() || args.pool_size.has_value())) {
        throw std::invalid_argument(
            "--name/--pool-size are only valid with 'upload'");
    }
    if (action != ClientAction::Download && args.out_path.has_value()) {
        throw std::invalid_argument("--out is only valid with 'download'");
    }
}

// Verifies that the action received exactly `expected` positional tokens
// (including the action name itself).
void require_positional_count(ClientAction action,
                              const std::vector<std::string>& pos,
                              std::size_t expected, std::string_view label) {
    if (pos.size() != expected) {
        if (expected == 1) {
            throw std::invalid_argument(
                "action '" + std::string(action_name(action)) +
                "' requires exactly 1 argument: <" + std::string(label) + ">");
        }
        throw std::invalid_argument("action '" +
                                    std::string(action_name(action)) +
                                    "' takes no positional arguments");
    }
}

} // namespace

std::string client_usage() {
    return "Usage:\n"
           "  dfg-client [options] ping\n"
           "  dfg-client [options] list [--limit N] [--cursor STR]\n"
           "  dfg-client [options] upload <file> [--name REMOTE] [--pool-size "
           "N]\n"
           "  dfg-client [options] download <remote_file> [--out PATH]\n"
           "  dfg-client [options] status <sha512_hex>\n"
           "  dfg-client [options] delete <remote_file>\n"
           "  dfg-client version\n"
           "  dfg-client -h | --help\n"
           "  dfg-client -v | --version\n"
           "\n"
           "Options (allowed before or after the action):\n"
           "  -c, --config <path>          Defaults JSON file (default: "
           "config/client.json if present)\n"
           "      --host <host>            Head server host (overrides "
           "config)\n"
           "  -p, --port <port>            Head server port 1..65535 "
           "(overrides config)\n"
           "      --io-timeout-ms <ms>     I/O timeout in ms (overrides "
           "config)\n"
           "      --verify-timeout-ms <ms> Upload verification timeout in ms "
           "(overrides config)\n"
           "  -h, --help                   Show this help message and exit\n"
           "  -v, --version                Show version information and exit\n"
           "\n"
           "Action options:\n"
           "  list:     --limit <n>  --cursor <str>\n"
           "  upload:   -n, --name <remote>  --pool-size <n> (0 = auto)\n"
           "  download: -o, --out <path>\n";
}

ClientCliResult parse_client_cli(int argc, char* const* argv,
                                 std::string_view default_config_path) {
    ClientCliResult result;
    const ParsedArgs args = scan_args(argc, argv);
    if (args.show_help) {
        result.show_help = true;
        return result;
    }
    if (args.show_version) {
        result.show_version = true;
        return result;
    }

    if (args.positionals.empty()) {
        throw std::invalid_argument(
            "missing action (expected ping, list, upload, download, status, "
            "delete, version)");
    }

    if (args.positionals[0] == "version") {
        if (args.positionals.size() != 1) {
            throw std::invalid_argument(
                "action 'version' takes no positional arguments");
        }
        if (args.limit.has_value() || args.cursor.has_value() ||
            args.remote_name.has_value() || args.pool_size.has_value() ||
            args.out_path.has_value()) {
            throw std::invalid_argument(
                "action 'version' does not accept action-specific options");
        }
        result.show_version = true;
        return result;
    }

    const ClientAction action = parse_action(args.positionals[0]);
    reject_unexpected_action_flags(action, args);

    const ClientDefaults defaults =
        load_effective_defaults(args.config_path, default_config_path);

    ClientConfig cfg;
    cfg.action = action;
    cfg.host = args.host.value_or(defaults.host);
    cfg.port = args.port.value_or(defaults.port);
    cfg.io_timeout_ms = args.io_timeout_ms.value_or(defaults.io_timeout_ms);
    cfg.verify_timeout_ms =
        args.verify_timeout_ms.value_or(defaults.verify_timeout_ms);
    cfg.limit = args.limit.value_or(defaults.limit);
    cfg.pool_size = args.pool_size.value_or(defaults.pool_size);

    if (cfg.host.empty()) {
        throw std::invalid_argument(
            "missing --host (pass --host or set 'host' in config file)");
    }
    if (cfg.port == 0) {
        throw std::invalid_argument(
            "missing --port (pass --port or set 'port' in config file)");
    }

    switch (action) {
    case ClientAction::Ping:
        require_positional_count(action, args.positionals, 1, "");
        break;
    case ClientAction::List:
        require_positional_count(action, args.positionals, 1, "");
        cfg.cursor = args.cursor.value_or("");
        break;
    case ClientAction::Upload:
        require_positional_count(action, args.positionals, 2, "file");
        cfg.file = args.positionals[1];
        if (cfg.file.empty()) {
            throw std::invalid_argument("upload <file> cannot be empty");
        }
        cfg.remote_name = args.remote_name.value_or("");
        if (cfg.remote_name.empty()) {
            cfg.remote_name =
                std::filesystem::path(cfg.file).filename().string();
        }
        break;
    case ClientAction::Download:
        require_positional_count(action, args.positionals, 2, "remote_file");
        cfg.file = args.positionals[1];
        if (cfg.file.empty()) {
            throw std::invalid_argument(
                "download <remote_file> cannot be empty");
        }
        cfg.out_path = args.out_path.value_or("");
        if (cfg.out_path.empty()) {
            cfg.out_path = cfg.file;
        }
        break;
    case ClientAction::Status: {
        require_positional_count(action, args.positionals, 2, "sha512_hex");
        cfg.file = args.positionals[1];
        const auto hash = dfg::crypto::hex_to_sha512(cfg.file);
        if (!hash.has_value()) {
            throw std::invalid_argument(
                "status argument must be a valid 128-char hex SHA-512 digest");
        }
        cfg.status_hash = *hash;
        break;
    }
    case ClientAction::Delete:
        require_positional_count(action, args.positionals, 2, "remote_file");
        cfg.file = args.positionals[1];
        if (cfg.file.empty()) {
            throw std::invalid_argument("delete <remote_file> cannot be empty");
        }
        break;
    }

    result.config = std::move(cfg);
    return result;
}

} // namespace dfg::client
