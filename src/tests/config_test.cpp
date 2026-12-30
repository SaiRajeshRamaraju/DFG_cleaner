#include "client/cli/client_cli.hpp"
#include "client/cli/client_config.hpp"
#include "server/chunk_server/chunk_config.hpp"
#include "server/head_server/head_config.hpp"
#include "server/include/server_lifecycle.hpp"
#include "utils/config/config.hpp"
#include "utils/config/json.hpp"
#include "utils/version.hpp"

#include <chrono>
#include <initializer_list>
#include <iostream>
#include <stdexcept>
#include <string>
#include <string_view>
#include <vector>

namespace {

using dfg::client::ClientAction;
using dfg::config::JsonValue;
using dfg::config::parse_json;

void assert_true(bool cond, const std::string& msg) {
    if (!cond)
        throw std::runtime_error("ASSERTION FAILED: " + msg);
}

template <typename Fn>
void assert_throws_invalid(Fn&& fn, const std::string& label) {
    try {
        fn();
    } catch (const std::invalid_argument&) {
        return;
    }
    throw std::runtime_error("EXPECTED std::invalid_argument: " + label);
}

void test_cfg_port() {
    assert_true(
        dfg::config::cfg_port(parse_json(R"({"port": 0})"), "port", true) == 0,
        "cfg_port allows 0 when allow_zero=true");
    assert_true(dfg::config::cfg_port(parse_json(R"({"port": 65535})"), "port",
                                      false) == 65535,
                "cfg_port accepts 65535");
    assert_throws_invalid(
        [] {
            (void)dfg::config::cfg_port(parse_json(R"({"port": 0})"), "port",
                                        false);
        },
        "cfg_port rejects 0 when allow_zero=false");
    assert_throws_invalid(
        [] {
            (void)dfg::config::cfg_port(parse_json(R"({"port": -1})"), "port",
                                        true);
        },
        "cfg_port rejects negative");
    assert_throws_invalid(
        [] {
            (void)dfg::config::cfg_port(parse_json(R"({"port": 65536})"),
                                        "port", true);
        },
        "cfg_port rejects >65535");
    assert_throws_invalid(
        [] { (void)dfg::config::cfg_port(parse_json(R"({})"), "port", true); },
        "cfg_port rejects missing key");
    assert_throws_invalid(
        [] {
            (void)dfg::config::cfg_port(parse_json(R"({"port": "9000"})"),
                                        "port", true);
        },
        "cfg_port rejects string");
}

void test_checked_in_configs() {
    const std::string cfg_dir = DFG_CONFIG_DIR;

    const auto head =
        dfg::head_server::load_head_config(cfg_dir + "/head_server.json");
    assert_true(head.server.port == 9000, "head_server.json port");
    assert_true(head.server.head_id == "head-1", "head_server.json head_id");
    assert_true(head.server.replication_factor == 1, "head_server.json rf");

    const auto chunk =
        dfg::cluster_server::load_chunk_config(cfg_dir + "/chunk_server.json");
    assert_true(chunk.server.port == 9101, "chunk_server.json port");
    assert_true(chunk.server.node_id == "chunk-1", "chunk_server.json node_id");
    assert_true(chunk.storage_dir == "/var/dfg/chunks",
                "chunk_server.json storage_dir");

    const auto client =
        dfg::client::load_client_defaults(cfg_dir + "/client.json");
    assert_true(client.host == "127.0.0.1", "client.json host");
    assert_true(client.port == 9000, "client.json port");
    assert_true(client.pool_size == 0, "client.json pool_size");
    assert_true(client.limit == 40, "client.json limit");
    assert_true(client.io_timeout_ms == 30000, "client.json io_timeout_ms");
    assert_true(client.verify_timeout_ms == 60000,
                "client.json verify_timeout_ms");
}

void test_head_config() {
    const auto cfg = dfg::head_server::parse_head_config(parse_json(R"({
        "port": 0,
        "chunk_servers": [
            {"node_id": "c1", "host": "10.0.0.1", "port": 9101},
            {"host": "10.0.0.2", "port": 9102},
            "c3=10.0.0.3:9103",
            "10.0.0.4:9104"
        ]
    })"));
    assert_true(cfg.server.bind_host == "0.0.0.0", "head default bind_host");
    assert_true(cfg.server.port == 0, "head allows port 0");
    assert_true(cfg.server.head_id == "head-0", "head default head_id");
    assert_true(cfg.server.replication_factor == 1, "head default rf");
    assert_true(cfg.server.verification_lease == std::chrono::seconds(300),
                "head default lease");
    assert_true(cfg.initial_chunk_servers.size() == 4,
                "head parsed 4 chunk servers");
    assert_true(cfg.initial_chunk_servers[0].node_id == "c1", "object node_id");
    assert_true(cfg.initial_chunk_servers[1].node_id == "10.0.0.2:9102",
                "object auto node_id");
    assert_true(cfg.initial_chunk_servers[2].node_id == "c3" &&
                    cfg.initial_chunk_servers[2].port == 9103,
                "string id=host:port");
    assert_true(cfg.initial_chunk_servers[3].node_id == "10.0.0.4:9104",
                "string auto node_id");

    assert_throws_invalid(
        [] { (void)dfg::head_server::parse_head_config(parse_json("[]")); },
        "head rejects non-object root");
    assert_throws_invalid(
        [] {
            (void)dfg::head_server::parse_head_config(
                parse_json(R"({"port": 9000, "replication_factor": 0})"));
        },
        "head rejects zero replication_factor");
    assert_throws_invalid(
        [] {
            (void)dfg::head_server::parse_head_config(parse_json(R"({
                "port": 9000,
                "max_chunk_size": 100,
                "chunk_size_override": 101
            })"));
        },
        "head rejects override > max_chunk_size");
    assert_throws_invalid(
        [] {
            (void)dfg::head_server::parse_head_config(parse_json(
                R"({"port": 9000, "chunk_servers": ["bad-endpoint"]})"));
        },
        "head rejects malformed chunk_servers string");
    assert_throws_invalid(
        [] {
            (void)dfg::head_server::parse_head_config(
                parse_json(R"({"port": 9000, "chunk_servers": [123]})"));
        },
        "head rejects non-object/string chunk_servers entry");
    assert_throws_invalid(
        [] {
            (void)dfg::head_server::parse_head_config(parse_json(
                R"({"port": 9000, "chunk_servers": ["127.0.0.1:0"]})"));
        },
        "head rejects port 0 in chunk_servers");
    assert_throws_invalid(
        [] {
            (void)dfg::head_server::parse_head_config(
                parse_json(R"({"port": 9000, "max_chunk_size": 0})"));
        },
        "head rejects zero max_chunk_size");
    assert_throws_invalid(
        [] {
            (void)dfg::head_server::parse_head_config(
                parse_json(R"({"port": 9000, "io_timeout_ms": 0})"));
        },
        "head rejects zero io_timeout_ms");
    assert_throws_invalid(
        [] {
            (void)dfg::head_server::parse_head_config(
                parse_json(R"({"port": 9000, "heartbeat_interval_ms": 0})"));
        },
        "head rejects zero heartbeat_interval_ms");
    assert_throws_invalid(
        [] {
            (void)dfg::head_server::parse_head_config(parse_json(
                R"({"port": 9000, "heartbeat_interval_ms": 3000, "node_heartbeat_timeout_ms": 2000})"));
        },
        "head rejects node_heartbeat_timeout_ms < heartbeat_interval_ms");
    assert_true(
        dfg::head_server::parse_head_config(
            parse_json(R"({"port": 9000, "node_heartbeat_timeout_ms": 0})"))
                .server.node_heartbeat_timeout == std::chrono::milliseconds(0),
        "head allows node_heartbeat_timeout_ms=0 to disable expiry");
}

void test_chunk_config() {
    const auto cfg =
        dfg::cluster_server::parse_chunk_config(parse_json(R"({"port": 0})"));
    assert_true(cfg.storage_dir == "/var/dfg/chunks",
                "chunk default storage_dir");
    assert_true(cfg.server.bind_host == "0.0.0.0", "chunk default bind_host");
    assert_true(cfg.server.port == 0, "chunk allows port 0");
    assert_true(cfg.server.advertise_host == "127.0.0.1",
                "chunk default advertise_host");
    assert_true(cfg.server.worker_threads == 8, "chunk default worker_threads");
    assert_true(cfg.server.max_pending_connections == 128,
                "chunk default backlog");
    assert_true(cfg.server.io_timeout_ms == 30000, "chunk default timeout");

    assert_throws_invalid(
        [] { (void)dfg::cluster_server::parse_chunk_config(parse_json("[]")); },
        "chunk rejects non-object root");
    assert_throws_invalid(
        [] {
            (void)dfg::cluster_server::parse_chunk_config(parse_json(R"({})"));
        },
        "chunk rejects missing port");
    assert_throws_invalid(
        [] {
            (void)dfg::cluster_server::parse_chunk_config(
                parse_json(R"({"port": 70000})"));
        },
        "chunk rejects out-of-range port");
    assert_throws_invalid(
        [] {
            (void)dfg::cluster_server::parse_chunk_config(
                parse_json(R"({"port": 9101, "max_chunk_size": 0})"));
        },
        "chunk rejects zero max_chunk_size");
    assert_throws_invalid(
        [] {
            (void)dfg::cluster_server::parse_chunk_config(
                parse_json(R"({"port": 9101, "worker_threads": 0})"));
        },
        "chunk rejects zero worker_threads");
    assert_throws_invalid(
        [] {
            (void)dfg::cluster_server::parse_chunk_config(
                parse_json(R"({"port": 9101, "io_timeout_ms": 0})"));
        },
        "chunk rejects zero io_timeout_ms");
    assert_throws_invalid(
        [] {
            (void)dfg::cluster_server::parse_chunk_config(
                parse_json(R"({"port": 9101, "heartbeat_interval_ms": 0})"));
        },
        "chunk rejects zero heartbeat_interval_ms");
    assert_throws_invalid(
        [] {
            (void)dfg::cluster_server::parse_chunk_config(parse_json(
                R"({"port": 9101, "heartbeat_interval_ms": 3000, "heartbeat_max_backoff_ms": 1000})"));
        },
        "chunk rejects heartbeat_max_backoff_ms < heartbeat_interval_ms");
}

dfg::client::ClientCliResult run_cli(std::initializer_list<const char*> args,
                                     std::string_view default_cfg = "") {
    std::vector<std::string> storage;
    storage.reserve(args.size());
    for (const char* a : args)
        storage.emplace_back(a);
    std::vector<char*> argv;
    argv.reserve(storage.size());
    for (auto& s : storage)
        argv.push_back(s.data());
    return dfg::client::parse_client_cli(static_cast<int>(argv.size()),
                                         argv.data(), default_cfg);
}

void test_client_config() {
    const auto empty_defaults =
        dfg::client::parse_client_defaults(parse_json("{}"));
    assert_true(empty_defaults.host.empty(), "client empty defaults host");
    assert_true(empty_defaults.port == 0, "client empty defaults port");
    assert_true(empty_defaults.io_timeout_ms == 30000,
                "client default io_timeout_ms");
    assert_true(empty_defaults.verify_timeout_ms == 60000,
                "client default verify_timeout_ms");
    assert_true(empty_defaults.pool_size == 0, "client default pool_size");
    assert_true(empty_defaults.limit == 40, "client default limit");

    const auto custom = dfg::client::parse_client_defaults(parse_json(R"({
        "host": "10.0.0.5",
        "port": 9500,
        "pool_size": -3,
        "limit": 10,
        "io_timeout_ms": 5000,
        "verify_timeout_ms": 12000
    })"));
    assert_true(custom.host == "10.0.0.5", "client custom host");
    assert_true(custom.port == 9500, "client custom port");
    assert_true(custom.pool_size == 0, "client clamps negative pool_size to 0");
    assert_true(custom.limit == 10, "client custom limit");
    assert_true(custom.io_timeout_ms == 5000, "client custom io_timeout_ms");
    assert_true(custom.verify_timeout_ms == 12000,
                "client custom verify_timeout_ms");

    assert_throws_invalid(
        [] { (void)dfg::client::parse_client_defaults(parse_json("null")); },
        "client rejects non-object root");
    assert_throws_invalid(
        [] {
            (void)dfg::client::parse_client_defaults(
                parse_json(R"({"port": 0})"));
        },
        "client rejects port 0");
    assert_throws_invalid(
        [] {
            (void)dfg::client::parse_client_defaults(
                parse_json(R"({"io_timeout_ms": -1})"));
        },
        "client rejects negative io_timeout_ms");
    assert_throws_invalid(
        [] {
            (void)dfg::client::parse_client_defaults(
                parse_json(R"({"verify_timeout_ms": -1})"));
        },
        "client rejects negative verify_timeout_ms");
    assert_throws_invalid(
        [] {
            (void)dfg::client::parse_client_defaults(
                parse_json(R"({"io_timeout_ms": 0})"));
        },
        "client rejects zero io_timeout_ms");
    assert_throws_invalid(
        [] {
            (void)dfg::client::parse_client_defaults(
                parse_json(R"({"verify_timeout_ms": 0})"));
        },
        "client rejects zero verify_timeout_ms");
}

void test_client_cli() {
    const std::string cfg_path = std::string(DFG_CONFIG_DIR) + "/client.json";

    const auto help_res = run_cli({"dfg-client", "--help"}, cfg_path);
    assert_true(help_res.show_help, "cli --help sets show_help");

    const auto ping_res = run_cli({"dfg-client", "ping"}, cfg_path);
    assert_true(ping_res.config.action == ClientAction::Ping,
                "cli ping uses defaults");
    assert_true(ping_res.config.host == "127.0.0.1" &&
                    ping_res.config.port == 9000,
                "cli ping inherits host/port from client.json");

    const auto list_res =
        run_cli({"dfg-client", "--host", "10.0.0.1", "-p", "9010", "list",
                 "--limit=12", "--cursor", "abc"},
                cfg_path);
    assert_true(list_res.config.action == ClientAction::List,
                "cli list action");
    assert_true(list_res.config.host == "10.0.0.1" &&
                    list_res.config.port == 9010,
                "cli overrides host/port");
    assert_true(list_res.config.limit == 12 && list_res.config.cursor == "abc",
                "cli list flags");

    const auto up_res =
        run_cli({"dfg-client", "upload", "/tmp/dir/sample.bin", "--host",
                 "127.0.0.1", "--port=9000", "--pool-size", "4"},
                "");
    assert_true(up_res.config.action == ClientAction::Upload,
                "cli upload action");
    assert_true(up_res.config.file == "/tmp/dir/sample.bin", "cli upload file");
    assert_true(up_res.config.remote_name == "sample.bin",
                "cli upload defaults remote_name");
    assert_true(up_res.config.pool_size == 4, "cli upload pool_size");

    const auto up_named = run_cli(
        {"dfg-client", "upload", "--name", "custom.bin", "--", "-weird.bin"},
        cfg_path);
    assert_true(up_named.config.file == "-weird.bin",
                "cli supports -- before leading-dash file");
    assert_true(up_named.config.remote_name == "custom.bin",
                "cli upload explicit name");

    const auto dl_res =
        run_cli({"dfg-client", "download", "remote.bin"}, cfg_path);
    assert_true(dl_res.config.action == ClientAction::Download,
                "cli download action");
    assert_true(dl_res.config.out_path == "remote.bin",
                "cli download defaults out_path");

    const auto dl_out =
        run_cli({"dfg-client", "download", "remote.bin", "-o", "/tmp/out.bin"},
                cfg_path);
    assert_true(dl_out.config.out_path == "/tmp/out.bin",
                "cli download explicit out");

    const std::string valid_hex(128, 'a');
    const auto st_res =
        run_cli({"dfg-client", "status", valid_hex.c_str()}, cfg_path);
    assert_true(st_res.config.action == ClientAction::Status,
                "cli status action");
    assert_true(st_res.config.status_hash[0] == 0xaa &&
                    st_res.config.status_hash[63] == 0xaa,
                "cli status decodes SHA-512 hex");

    const auto del_res = run_cli({"dfg-client", "delete", "foo.bin"}, cfg_path);
    assert_true(del_res.config.action == ClientAction::Delete &&
                    del_res.config.file == "foo.bin",
                "cli delete action");

    assert_throws_invalid([] { (void)run_cli({"dfg-client"}, ""); },
                          "cli requires action");
    assert_throws_invalid(
        [&] { (void)run_cli({"dfg-client", "bogus"}, cfg_path); },
        "cli rejects unknown action");
    assert_throws_invalid(
        [&] { (void)run_cli({"dfg-client", "upload"}, cfg_path); },
        "cli upload requires file");
    assert_throws_invalid(
        [&] { (void)run_cli({"dfg-client", "ping", "extra"}, cfg_path); },
        "cli ping rejects extra positional");
    assert_throws_invalid(
        [&] {
            (void)run_cli(
                {"dfg-client", "download", "a.bin", "--name", "b.bin"},
                cfg_path);
        },
        "cli rejects --name on download");
    assert_throws_invalid(
        [&] {
            (void)run_cli({"dfg-client", "upload", "a.bin", "--out", "b.bin"},
                          cfg_path);
        },
        "cli rejects --out on upload");
    assert_throws_invalid(
        [&] {
            (void)run_cli({"dfg-client", "ping", "--limit", "5"}, cfg_path);
        },
        "cli rejects --limit on ping");
    assert_throws_invalid(
        [&] {
            (void)run_cli({"dfg-client", "--limit", "5", "ping"}, cfg_path);
        },
        "cli rejects --limit before ping");
    assert_throws_invalid(
        [&] { (void)run_cli({"dfg-client", "--help=extra"}, cfg_path); },
        "cli rejects value attached to --help");
    assert_throws_invalid(
        [&] { (void)run_cli({"dfg-client", "ping", "--port="}, cfg_path); },
        "cli rejects empty inline --port=");
    const auto help_text = dfg::client::client_usage();
    assert_true(help_text.find("upload") != std::string::npos &&
                    help_text.find("--verify-timeout-ms") !=
                        std::string::npos &&
                    help_text.find("Action options:") != std::string::npos,
                "cli usage generated by argparse");
    assert_throws_invalid(
        [&] {
            (void)run_cli({"dfg-client", "status", "not-a-hash"}, cfg_path);
        },
        "cli status rejects invalid SHA-512 hex");
    assert_throws_invalid([] { (void)run_cli({"dfg-client", "ping"}, ""); },
                          "cli requires host/port when no config file");
    assert_throws_invalid(
        [&] {
            (void)run_cli({"dfg-client", "ping", "--port", "9000abc"},
                          cfg_path);
        },
        "cli rejects trailing junk in port");
    assert_throws_invalid(
        [&] {
            (void)run_cli(
                {"dfg-client", "upload", "a.bin", "--pool-size", "-1"},
                cfg_path);
        },
        "cli rejects negative pool_size");
    assert_throws_invalid(
        [&] { (void)run_cli({"dfg-client", "--bogus", "ping"}, cfg_path); },
        "cli rejects unknown option");
    assert_throws_invalid(
        [&] {
            (void)run_cli({"dfg-client", "upload", "a.bin", "--name", ""},
                          cfg_path);
        },
        "cli rejects empty --name");
    assert_throws_invalid(
        [&] {
            (void)run_cli({"dfg-client", "download", "a.bin", "--out", ""},
                          cfg_path);
        },
        "cli rejects empty --out");

    bool missing_explicit_threw = false;
    try {
        (void)run_cli(
            {"dfg-client", "--config", "/nonexistent/client.json", "ping"},
            cfg_path);
    } catch (const std::runtime_error&) {
        missing_explicit_threw = true;
    }
    assert_true(missing_explicit_threw,
                "cli throws when explicit --config does not exist");
}

void test_versions() {
    auto expected_semver = [](int maj, int min, int pat) {
        return std::to_string(maj) + "." + std::to_string(min) + "." +
               std::to_string(pat);
    };
    assert_true(dfg::version::CLIENT_VERSION ==
                    expected_semver(dfg::version::CLIENT_MAJOR,
                                    dfg::version::CLIENT_MINOR,
                                    dfg::version::CLIENT_PATCH),
                "client version matches major.minor.patch");
    assert_true(dfg::version::HEAD_SERVER_VERSION ==
                    expected_semver(dfg::version::HEAD_SERVER_MAJOR,
                                    dfg::version::HEAD_SERVER_MINOR,
                                    dfg::version::HEAD_SERVER_PATCH),
                "head server version matches major.minor.patch");
    assert_true(dfg::version::CHUNK_SERVER_VERSION ==
                    expected_semver(dfg::version::CHUNK_SERVER_MAJOR,
                                    dfg::version::CHUNK_SERVER_MINOR,
                                    dfg::version::CHUNK_SERVER_PATCH),
                "chunk server version matches major.minor.patch");

    assert_true(
        dfg::version::format_component_version("dfg-client", "0.1.0", 1) ==
            "dfg-client 0.1.0 (protocol v1)",
        "format_component_version formats cleanly");

    assert_true(run_cli({"dfg-client", "--version"}, "").show_version,
                "cli --version");
    assert_true(run_cli({"dfg-client", "-v"}, "").show_version, "cli -v");
    assert_true(run_cli({"dfg-client", "version"}, "").show_version,
                "cli version subcommand");
    assert_throws_invalid(
        [] { (void)run_cli({"dfg-client", "version", "extra"}, ""); },
        "cli version rejects extra positional");
    assert_throws_invalid(
        [] { (void)run_cli({"dfg-client", "version", "--name", "foo"}, ""); },
        "cli version rejects action-specific options");

    std::string bin = "dfg-head-server";
    std::string flag_long = "--version";
    std::string flag_short = "-v";
    std::string cfg = "config/head_server.json";
    char* argv_long[] = {bin.data(), flag_long.data()};
    char* argv_short[] = {bin.data(), flag_short.data()};
    char* argv_cfg[] = {bin.data(), cfg.data()};
    char* argv_extra[] = {bin.data(), flag_long.data(), cfg.data()};
    assert_true(dfg::server_common::is_version_flag(2, argv_long),
                "server --version");
    assert_true(dfg::server_common::is_version_flag(2, argv_short),
                "server -v");
    assert_true(!dfg::server_common::is_version_flag(2, argv_cfg),
                "server config arg not version");
    assert_true(!dfg::server_common::is_version_flag(3, argv_extra),
                "server extra arg rejected");
    assert_true(!dfg::server_common::is_version_flag(1, argv_long),
                "server no arg not version");
}

} // namespace

int main() {
    try {
        test_cfg_port();
        test_checked_in_configs();
        test_head_config();
        test_chunk_config();
        test_client_config();
        test_client_cli();
        test_versions();
        std::cout << "config_test PASS\n";
        return 0;
    } catch (const std::exception& e) {
        std::cerr << "config_test FAIL: " << e.what() << "\n";
        return 1;
    }
}
