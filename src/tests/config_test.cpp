#include "client/client_config.hpp"
#include "server/chunk_server/chunk_config.hpp"
#include "server/head_server/head_config.hpp"
#include "utils/config.hpp"
#include "utils/json.hpp"

#include <chrono>
#include <iostream>
#include <stdexcept>
#include <string>
#include <string_view>

namespace {

using dfg::client::ClientAction;
using dfg::config::JsonValue;
using dfg::config::parse_json;

void assert_true(bool cond, const std::string& msg) {
    if (!cond) throw std::runtime_error("ASSERTION FAILED: " + msg);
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
    assert_true(dfg::config::cfg_port(parse_json(R"({"port": 0})"), "port", true) == 0,
                "cfg_port allows 0 when allow_zero=true");
    assert_true(dfg::config::cfg_port(parse_json(R"({"port": 65535})"), "port", false) == 65535,
                "cfg_port accepts 65535");
    assert_throws_invalid([] {
        (void)dfg::config::cfg_port(parse_json(R"({"port": 0})"), "port", false);
    }, "cfg_port rejects 0 when allow_zero=false");
    assert_throws_invalid([] {
        (void)dfg::config::cfg_port(parse_json(R"({"port": -1})"), "port", true);
    }, "cfg_port rejects negative");
    assert_throws_invalid([] {
        (void)dfg::config::cfg_port(parse_json(R"({"port": 65536})"), "port", true);
    }, "cfg_port rejects >65535");
    assert_throws_invalid([] {
        (void)dfg::config::cfg_port(parse_json(R"({})"), "port", true);
    }, "cfg_port rejects missing key");
    assert_throws_invalid([] {
        (void)dfg::config::cfg_port(parse_json(R"({"port": "9000"})"), "port", true);
    }, "cfg_port rejects string");
}

void test_checked_in_configs() {
    const std::string cfg_dir = DFG_CONFIG_DIR;

    const auto head = dfg::head_server::load_head_config(cfg_dir + "/head_server.json");
    assert_true(head.server.port == 9000, "head_server.json port");
    assert_true(head.server.head_id == "head-1", "head_server.json head_id");
    assert_true(head.server.replication_factor == 1, "head_server.json rf");

    const auto chunk = dfg::cluster_server::load_chunk_config(cfg_dir + "/chunk_server.json");
    assert_true(chunk.server.port == 9101, "chunk_server.json port");
    assert_true(chunk.server.node_id == "chunk-1", "chunk_server.json node_id");
    assert_true(chunk.storage_dir == "/var/dfg/chunks", "chunk_server.json storage_dir");

    const auto client = dfg::client::load_client_config(cfg_dir + "/client.json");
    assert_true(client.host == "127.0.0.1", "client.json host");
    assert_true(client.port == 9000, "client.json port");
    assert_true(client.action == ClientAction::Ping, "client.json action");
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
    assert_true(cfg.server.verification_lease == std::chrono::seconds(300), "head default lease");
    assert_true(cfg.initial_chunk_servers.size() == 4, "head parsed 4 chunk servers");
    assert_true(cfg.initial_chunk_servers[0].node_id == "c1", "object node_id");
    assert_true(cfg.initial_chunk_servers[1].node_id == "10.0.0.2:9102", "object auto node_id");
    assert_true(cfg.initial_chunk_servers[2].node_id == "c3" &&
                cfg.initial_chunk_servers[2].port == 9103, "string id=host:port");
    assert_true(cfg.initial_chunk_servers[3].node_id == "10.0.0.4:9104", "string auto node_id");

    assert_throws_invalid([] {
        (void)dfg::head_server::parse_head_config(parse_json("[]"));
    }, "head rejects non-object root");
    assert_throws_invalid([] {
        (void)dfg::head_server::parse_head_config(parse_json(R"({"port": 9000, "replication_factor": 0})"));
    }, "head rejects zero replication_factor");
    assert_throws_invalid([] {
        (void)dfg::head_server::parse_head_config(parse_json(
            R"({"port": 9000, "max_chunk_size": 100, "chunk_size_override": 101})"));
    }, "head rejects override > max_chunk_size");
    assert_throws_invalid([] {
        (void)dfg::head_server::parse_head_config(parse_json(
            R"({"port": 9000, "chunk_servers": ["bad-endpoint"]})"));
    }, "head rejects malformed chunk_servers string");
    assert_throws_invalid([] {
        (void)dfg::head_server::parse_head_config(parse_json(
            R"({"port": 9000, "chunk_servers": [123]})"));
    }, "head rejects non-object/string chunk_servers entry");
}

void test_chunk_config() {
    const auto cfg = dfg::cluster_server::parse_chunk_config(parse_json(R"({"port": 0})"));
    assert_true(cfg.storage_dir == "/var/dfg/chunks", "chunk default storage_dir");
    assert_true(cfg.server.bind_host == "0.0.0.0", "chunk default bind_host");
    assert_true(cfg.server.port == 0, "chunk allows port 0");
    assert_true(cfg.server.advertise_host == "127.0.0.1", "chunk default advertise_host");
    assert_true(cfg.server.worker_threads == 8, "chunk default worker_threads");
    assert_true(cfg.server.max_pending_connections == 128, "chunk default backlog");
    assert_true(cfg.server.io_timeout_ms == 30000, "chunk default timeout");

    assert_throws_invalid([] {
        (void)dfg::cluster_server::parse_chunk_config(parse_json("[]"));
    }, "chunk rejects non-object root");
    assert_throws_invalid([] {
        (void)dfg::cluster_server::parse_chunk_config(parse_json(R"({})"));
    }, "chunk rejects missing port");
    assert_throws_invalid([] {
        (void)dfg::cluster_server::parse_chunk_config(parse_json(R"({"port": 70000})"));
    }, "chunk rejects out-of-range port");
}

void test_client_config() {
    const auto list_cfg = dfg::client::parse_client_config(parse_json(R"({
        "host": "127.0.0.1",
        "port": 9000,
        "action": "list",
        "limit": 10,
        "cursor": "abc"
    })"));
    assert_true(list_cfg.action == ClientAction::List, "client list action");
    assert_true(list_cfg.limit == 10 && list_cfg.cursor == "abc", "client list fields");

    const auto up_cfg = dfg::client::parse_client_config(parse_json(R"({
        "host": "127.0.0.1",
        "port": 9000,
        "action": "upload",
        "file": "/tmp/dir/sample.bin",
        "pool_size": -3
    })"));
    assert_true(up_cfg.action == ClientAction::Upload, "client upload action");
    assert_true(up_cfg.remote_name == "sample.bin", "client upload defaults remote_name to basename");
    assert_true(up_cfg.pool_size == 0, "client upload clamps negative pool_size to 0");

    const auto dl_cfg = dfg::client::parse_client_config(parse_json(R"({
        "host": "127.0.0.1",
        "port": 9000,
        "action": "download",
        "file": "remote.bin"
    })"));
    assert_true(dl_cfg.action == ClientAction::Download, "client download action");
    assert_true(dl_cfg.out_path == "remote.bin", "client download defaults out_path to file");

    const std::string valid_hex(128, 'a');
    const auto st_cfg = dfg::client::parse_client_config(parse_json(
        R"({"host":"127.0.0.1","port":9000,"action":"status","file":")" + valid_hex + R"("})"));
    assert_true(st_cfg.action == ClientAction::Status, "client status action");
    assert_true(st_cfg.status_hash[0] == 0xaa && st_cfg.status_hash[63] == 0xaa,
                "client status decodes SHA-512 hex");

    const auto del_cfg = dfg::client::parse_client_config(parse_json(
        R"({"host":"127.0.0.1","port":9000,"action":"delete","file":"foo.bin"})"));
    assert_true(del_cfg.action == ClientAction::Delete && del_cfg.file == "foo.bin",
                "client delete action");

    assert_throws_invalid([] {
        (void)dfg::client::parse_client_config(parse_json("null"));
    }, "client rejects non-object root");
    assert_throws_invalid([] {
        (void)dfg::client::parse_client_config(parse_json(
            R"({"host":"127.0.0.1","port":0,"action":"ping"})"));
    }, "client rejects port 0");
    assert_throws_invalid([] {
        (void)dfg::client::parse_client_config(parse_json(
            R"({"host":"127.0.0.1","port":9000,"action":"bogus"})"));
    }, "client rejects unknown action");
    assert_throws_invalid([] {
        (void)dfg::client::parse_client_config(parse_json(
            R"({"host":"127.0.0.1","port":9000,"action":"upload"})"));
    }, "client upload requires file");
    assert_throws_invalid([] {
        (void)dfg::client::parse_client_config(parse_json(
            R"({"host":"127.0.0.1","port":9000,"action":"status","file":"not-a-hash"})"));
    }, "client status rejects invalid SHA-512 hex");
}

} // namespace

int main() {
    try {
        test_cfg_port();
        test_checked_in_configs();
        test_head_config();
        test_chunk_config();
        test_client_config();
        std::cout << "config_test PASS\n";
        return 0;
    } catch (const std::exception& e) {
        std::cerr << "config_test FAIL: " << e.what() << "\n";
        return 1;
    }
}
