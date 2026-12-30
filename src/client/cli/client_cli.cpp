#include "client/cli/client_cli.hpp"

#include <argparse/argparse.hpp>

#include <array>
#include <charconv>
#include <cstdint>
#include <filesystem>
#include <limits>
#include <optional>
#include <sstream>
#include <stdexcept>
#include <string>
#include <string_view>
#include <system_error>
#include <utility>
#include <vector>

namespace dfg::client {
namespace {

// Maps a subcommand keyword to its ClientAction enum value.
struct ActionSpec {
    std::string_view name;
    ClientAction action;
};

constexpr std::array<ActionSpec, 6> kActionSpecs{{
    {"ping", ClientAction::Ping},
    {"list", ClientAction::List},
    {"upload", ClientAction::Upload},
    {"download", ClientAction::Download},
    {"status", ClientAction::Status},
    {"delete", ClientAction::Delete},
}};

// Raw option values populated by argparse before config merging and
// action-specific validation.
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
};

// Subparsers owned alongside the root ArgumentParser for dfg-client.
struct ClientParsers {
    argparse::ArgumentParser root;
    argparse::ArgumentParser ping;
    argparse::ArgumentParser list;
    argparse::ArgumentParser upload;
    argparse::ArgumentParser download;
    argparse::ArgumentParser status;
    argparse::ArgumentParser del;
    argparse::ArgumentParser version;

    // Constructs the root and subcommand parsers without auto-exiting on
    // --help or --version so callers can inspect ClientCliResult directly.
    ClientParsers()
        : root("dfg-client", "", argparse::default_arguments::none),
          ping("ping", "", argparse::default_arguments::none),
          list("list", "", argparse::default_arguments::none),
          upload("upload", "", argparse::default_arguments::none),
          download("download", "", argparse::default_arguments::none),
          status("status", "", argparse::default_arguments::none),
          del("delete", "", argparse::default_arguments::none),
          version("version", "", argparse::default_arguments::none) {}
};

// Parses a base-10 non-negative integer in [min_value, max_value] for flag.
// Throws std::invalid_argument on empty, non-numeric, or out-of-range input.
template <typename Int>
Int parse_non_negative_integer(std::string_view text, std::string_view flag,
                               Int min_value, Int max_value) {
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
    if (value < static_cast<uint64_t>(min_value) ||
        value > static_cast<uint64_t>(max_value)) {
        if (min_value > 0) {
            throw std::invalid_argument(std::string(flag) +
                                        " must be between " +
                                        std::to_string(min_value) + " and " +
                                        std::to_string(max_value));
        }
        throw std::invalid_argument(
            std::string(flag) + " value out of range: " + std::string(text));
    }
    return static_cast<Int>(value);
}

// Registers shared options on parser so they are accepted before or after the
// selected subcommand.
void add_common_options(argparse::ArgumentParser& parser, ParsedArgs& args) {
    parser.add_argument("-h", "--help")
        .flag()
        .help("show this help message and exit")
        .action([&args](const auto&) { args.show_help = true; });
    parser.add_argument("-v", "--version")
        .flag()
        .help("show version information and exit")
        .action([&args](const auto&) { args.show_version = true; });
    parser.add_argument("-c", "--config")
        .metavar("PATH")
        .help("defaults JSON file (default: config/client.json if present)")
        .action([&args](const std::string& val) {
            if (val.empty()) {
                throw std::invalid_argument("--config path cannot be empty");
            }
            args.config_path = val;
        });
    parser.add_argument("--host")
        .metavar("HOST")
        .help("head server host (overrides config)")
        .action([&args](const std::string& val) {
            if (val.empty()) {
                throw std::invalid_argument("--host cannot be empty");
            }
            args.host = val;
        });
    parser.add_argument("-p", "--port")
        .metavar("PORT")
        .help("head server port 1..65535 (overrides config)")
        .action([&args](const std::string& val) {
            args.port =
                parse_non_negative_integer<uint16_t>(val, "--port", 1, 65535);
        });
    parser.add_argument("--io-timeout-ms")
        .metavar("MS")
        .help("I/O timeout in ms (overrides config)")
        .action([&args](const std::string& val) {
            args.io_timeout_ms = parse_non_negative_integer<int>(
                val, "--io-timeout-ms", 0, std::numeric_limits<int>::max());
        });
    parser.add_argument("--verify-timeout-ms")
        .metavar("MS")
        .help("upload verification timeout in ms (overrides config)")
        .action([&args](const std::string& val) {
            args.verify_timeout_ms = parse_non_negative_integer<int>(
                val, "--verify-timeout-ms", 0, std::numeric_limits<int>::max());
        });
}

// Wires all global flags, subcommands, and action-specific options into p.
void configure_client_parsers(ClientParsers& p, ParsedArgs& args) {
    add_common_options(p.root, args);

    p.ping.add_description("check head server reachability");
    add_common_options(p.ping, args);

    p.list.add_description("list committed files");
    add_common_options(p.list, args);
    p.list.add_argument("--limit")
        .metavar("N")
        .help("maximum files to return")
        .action([&args](const std::string& val) {
            args.limit = parse_non_negative_integer<uint32_t>(
                val, "--limit", 0, std::numeric_limits<uint32_t>::max());
        });
    p.list.add_argument("--cursor")
        .metavar("STR")
        .help("pagination cursor")
        .action([&args](const std::string& val) { args.cursor = val; });

    p.upload.add_description("upload a local file");
    add_common_options(p.upload, args);
    p.upload.add_argument("file").nargs(0, 1).help("local file path to upload");
    p.upload.add_argument("-n", "--name")
        .metavar("REMOTE")
        .help("remote file name override")
        .action([&args](const std::string& val) {
            if (val.empty()) {
                throw std::invalid_argument("--name cannot be empty");
            }
            args.remote_name = val;
        });
    p.upload.add_argument("--pool-size")
        .metavar("N")
        .help("upload worker count (0 = auto)")
        .action([&args](const std::string& val) {
            args.pool_size =
                static_cast<std::size_t>(parse_non_negative_integer<int>(
                    val, "--pool-size", 0, std::numeric_limits<int>::max()));
        });

    p.download.add_description("download a remote file");
    add_common_options(p.download, args);
    p.download.add_argument("remote_file")
        .nargs(0, 1)
        .help("remote file name to download");
    p.download.add_argument("-o", "--out")
        .metavar("PATH")
        .help("local output path override")
        .action([&args](const std::string& val) {
            if (val.empty()) {
                throw std::invalid_argument("--out cannot be empty");
            }
            args.out_path = val;
        });

    p.status.add_description("query upload status by SHA-512 hex digest");
    add_common_options(p.status, args);
    p.status.add_argument("sha512_hex")
        .nargs(0, 1)
        .help("128-character hex SHA-512 digest");

    p.del.add_description("delete a remote file");
    add_common_options(p.del, args);
    p.del.add_argument("remote_file")
        .nargs(0, 1)
        .help("remote file name to delete");

    p.version.add_description("show version information and exit");
    add_common_options(p.version, args);

    p.root.add_subparser(p.ping);
    p.root.add_subparser(p.list);
    p.root.add_subparser(p.upload);
    p.root.add_subparser(p.download);
    p.root.add_subparser(p.status);
    p.root.add_subparser(p.del);
    p.root.add_subparser(p.version);
}

// Splits argv into tokens before `--` and literal positional tokens after `--`
// because p-ranav/argparse does not implement `--` end-of-options splitting.
void split_double_dash(int argc, char* const* argv,
                       std::vector<std::string>& tokens_out,
                       std::vector<std::string>& after_dd_out) {
    tokens_out.clear();
    after_dd_out.clear();
    if (!argv || argc <= 0) {
        tokens_out.emplace_back("dfg-client");
        return;
    }
    tokens_out.emplace_back(argv[0]);
    bool after_dd = false;
    for (int i = 1; i < argc; ++i) {
        const std::string_view tok(argv[i]);
        if (!after_dd && tok == "--") {
            after_dd = true;
            continue;
        }
        if (after_dd) {
            after_dd_out.emplace_back(tok);
        } else {
            tokens_out.emplace_back(tok);
        }
    }
}

// Returns the name of the matched subcommand, or empty string if none matched.
std::string_view selected_subcommand(const ClientParsers& p) {
    for (const auto& spec : kActionSpecs) {
        if (p.root.is_subcommand_used(spec.name)) {
            return spec.name;
        }
    }
    if (p.root.is_subcommand_used("version")) {
        return "version";
    }
    return {};
}

// Extracts the single required positional argument for subparser, combining
// any token parsed by argparse with tokens supplied after `--`.
std::string require_single_positional(const argparse::ArgumentParser& subparser,
                                      std::string_view action_name,
                                      std::string_view arg_name,
                                      const std::vector<std::string>& after_dd,
                                      std::string_view label) {
    std::vector<std::string> values;
    if (subparser.is_used(arg_name)) {
        values.push_back(subparser.get<std::string>(arg_name));
    }
    values.insert(values.end(), after_dd.begin(), after_dd.end());
    if (values.size() != 1) {
        throw std::invalid_argument("action '" + std::string(action_name) +
                                    "' requires exactly 1 argument: <" +
                                    std::string(label) + ">");
    }
    return std::move(values[0]);
}

// Maps a subcommand name in kActionSpecs to its ClientAction enum value.
ClientAction action_from_name(std::string_view name) {
    for (const auto& spec : kActionSpecs) {
        if (spec.name == name) {
            return spec.action;
        }
    }
    throw std::invalid_argument(
        "unknown action '" + std::string(name) +
        "' (expected ping, list, upload, download, status, delete, version)");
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

} // namespace

std::string client_usage() {
    ParsedArgs unused;
    ClientParsers parsers;
    configure_client_parsers(parsers, unused);

    std::ostringstream out;
    out << parsers.root.help().str()
        << "\nOptions may appear before or after the action.\n"
        << "Action options:\n"
        << "  list:     --limit <N>  --cursor <STR>\n"
        << "  upload:   -n, --name <REMOTE>  --pool-size <N> (0 = auto)\n"
        << "  download: -o, --out <PATH>\n";
    return out.str();
}

ClientCliResult parse_client_cli(int argc, char* const* argv,
                                 std::string_view default_config_path) {
    ClientCliResult result;
    ParsedArgs args;
    ClientParsers parsers;
    configure_client_parsers(parsers, args);

    std::vector<std::string> tokens;
    std::vector<std::string> after_dd;
    split_double_dash(argc, argv, tokens, after_dd);

    try {
        parsers.root.parse_args(tokens);
    } catch (const std::invalid_argument&) {
        throw;
    } catch (const std::runtime_error& e) {
        // Normalize argparse's std::runtime_error to std::invalid_argument.
        throw std::invalid_argument(e.what());
    }

    if (args.show_help) {
        result.show_help = true;
        return result;
    }
    if (args.show_version) {
        result.show_version = true;
        return result;
    }

    const std::string_view cmd = selected_subcommand(parsers);
    if (cmd.empty()) {
        throw std::invalid_argument(
            "missing action (expected ping, list, upload, download, status, "
            "delete, version)");
    }

    if (cmd == "version") {
        if (!after_dd.empty()) {
            throw std::invalid_argument(
                "action 'version' takes no positional arguments");
        }
        result.show_version = true;
        return result;
    }

    const ClientAction action = action_from_name(cmd);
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
        if (!after_dd.empty()) {
            throw std::invalid_argument(
                "action 'ping' takes no positional arguments");
        }
        break;
    case ClientAction::List:
        if (!after_dd.empty()) {
            throw std::invalid_argument(
                "action 'list' takes no positional arguments");
        }
        cfg.cursor = args.cursor.value_or("");
        break;
    case ClientAction::Upload:
        cfg.file = require_single_positional(parsers.upload, "upload", "file",
                                             after_dd, "file");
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
        cfg.file =
            require_single_positional(parsers.download, "download",
                                      "remote_file", after_dd, "remote_file");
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
        cfg.file = require_single_positional(
            parsers.status, "status", "sha512_hex", after_dd, "sha512_hex");
        const auto hash = dfg::crypto::hex_to_sha512(cfg.file);
        if (!hash.has_value()) {
            throw std::invalid_argument(
                "status argument must be a valid 128-char hex SHA-512 digest");
        }
        cfg.status_hash = *hash;
        break;
    }
    case ClientAction::Delete:
        cfg.file = require_single_positional(
            parsers.del, "delete", "remote_file", after_dd, "remote_file");
        if (cfg.file.empty()) {
            throw std::invalid_argument("delete <remote_file> cannot be empty");
        }
        break;
    }

    result.config = std::move(cfg);
    return result;
}

} // namespace dfg::client
