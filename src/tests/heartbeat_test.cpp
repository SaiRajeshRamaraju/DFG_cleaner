#include "network/heartbeat/heartbeat_client.hpp"
#include "network/rpc/rpc_codec.hpp"
#include "network/rpc/rpc_frame.hpp"
#include "network/transport/tcp_transport.hpp"
#include "server/chunk_server/chunk_server.hpp"
#include "server/chunk_server/storage/chunk_store.hpp"
#include "server/head_server/head_server.hpp"
#include "server/head_server/metadata/in_memory_metadata_store.hpp"
#include "utils/crypto/sha256.hpp"

#include <atomic>
#include <chrono>
#include <cstdint>
#include <filesystem>
#include <iostream>
#include <stdexcept>
#include <string>
#include <thread>
#include <unistd.h>
#include <vector>

namespace fs = std::filesystem;
using namespace dfg::protocol;

namespace {

struct TempDirGuard {
    fs::path path;
    ~TempDirGuard() {
        std::error_code ec;
        if (!path.empty())
            fs::remove_all(path, ec);
    }
};

void assert_true(bool cond, const std::string& msg) {
    if (!cond)
        throw std::runtime_error("ASSERTION FAILED: " + msg);
}

uint16_t reserve_ephemeral_port() {
    dfg::net::TcpListener l;
    l.bind_and_listen("127.0.0.1", 0, 1);
    const uint16_t port = l.local_port();
    l.stop();
    return port;
}

template <typename Pred>
bool wait_until(Pred&& pred, int timeout_ms = 5000, int step_ms = 20) {
    const auto deadline = std::chrono::steady_clock::now() +
                          std::chrono::milliseconds(timeout_ms);
    while (std::chrono::steady_clock::now() < deadline) {
        if (pred())
            return true;
        std::this_thread::sleep_for(std::chrono::milliseconds(step_ms));
    }
    return pred();
}

void test_metadata_heartbeat_expiry_and_read_order() {
    dfg::metadata::InMemoryMetadataStore meta;
    meta.set_node_heartbeat_timeout(std::chrono::milliseconds(100));

    assert_true(!meta.record_node_heartbeat("unknown",
                                            std::chrono::steady_clock::now()),
                "unknown node heartbeat must return false");

    meta.register_chunk_server({"n1", "127.0.0.1", 9101});
    meta.register_chunk_server({"n2", "127.0.0.1", 9102});
    assert_true(meta.list_chunk_servers().size() == 2,
                "both nodes should start healthy");

    const std::vector<uint8_t> data(64, 0x42);
    const auto fh = dfg::crypto::sha512(data);
    const auto ch = dfg::crypto::sha256(data);
    assert_true(
        meta.register_upload({"hb.bin", data.size(), fh, 1, 4096,
                              HashAlgorithm::Sha512, HashAlgorithm::Sha256},
                             "head-1")
            .ok,
        "register hb.bin");
    assert_true(meta.register_manifest_part({fh, 0, {ch}}).ok,
                "manifest hb.bin");
    assert_true(meta.finalize_manifest(fh).ok, "finalize hb.bin");
    assert_true(meta.get_chunk_transfer_plan(fh, 0, 2).ok,
                "RF=2 plan should succeed while both nodes are healthy");

    // Let n1 expire while keeping n2 fresh.
    std::this_thread::sleep_for(std::chrono::milliseconds(70));
    assert_true(
        meta.record_node_heartbeat("n2", std::chrono::steady_clock::now()),
        "n2 heartbeat should succeed");
    std::this_thread::sleep_for(std::chrono::milliseconds(70));
    assert_true(
        meta.record_node_heartbeat("n2", std::chrono::steady_clock::now()),
        "n2 heartbeat refresh should succeed");

    const auto live = meta.list_chunk_servers();
    assert_true(live.size() == 1 && live[0].node_id == "n2",
                "only n2 should remain healthy after n1 expires");
    const auto degraded_plan = meta.get_chunk_transfer_plan(fh, 0, 2);
    assert_true(!degraded_plan.ok &&
                    degraded_plan.error_code == ErrorCode::MetadataUnavailable,
                "RF=2 plan must fail with MetadataUnavailable when only 1 "
                "healthy node remains");

    // Commit file with both n1 (stale) and n2 (healthy); metadata must keep
    // both and list healthy n2 first.
    assert_true(meta.record_replica_accepted(fh, 0, "n1", 2).ok, "accept n1");
    assert_true(meta.record_replica_accepted(fh, 0, "n2", 2).chunk_accepted,
                "accept n2");
    assert_true(meta.begin_verification(fh, "head-1", std::chrono::seconds(30))
                        .status ==
                    dfg::metadata::BeginVerificationStatus::Started,
                "begin verify");
    assert_true(meta.commit_verified_content(fh, "head-1"), "commit hb.bin");

    const auto file_meta = meta.get_file_metadata("hb.bin");
    assert_true(file_meta.has_value() && file_meta->chunks.size() == 1 &&
                    file_meta->chunks[0].replicas.size() == 2 &&
                    file_meta->chunks[0].replicas[0].node_id == "n2" &&
                    file_meta->chunks[0].replicas[1].node_id == "n1",
                "get_file_metadata must retain stale fallback and order "
                "healthy replicas first");

    // Heartbeat revives n1.
    assert_true(
        meta.record_node_heartbeat("n1", std::chrono::steady_clock::now()),
        "n1 heartbeat should revive stale node");
    assert_true(meta.list_chunk_servers().size() == 2,
                "both nodes should be healthy again after n1 heartbeat");

    // Timeout == 0 disables expiry.
    meta.set_node_heartbeat_timeout(std::chrono::milliseconds(0));
    std::this_thread::sleep_for(std::chrono::milliseconds(20));
    assert_true(meta.list_chunk_servers().size() == 2,
                "timeout=0 must disable heartbeat expiry");
}

void test_generic_heartbeat_client_without_register_fn() {
    dfg::net::TcpListener lb;
    lb.bind_and_listen("127.0.0.1", 0, 8);
    const uint16_t lb_port = lb.local_port();

    std::atomic<bool> stop_lb{false};
    std::atomic<int> beats{0};
    std::thread lb_thread([&] {
        while (!stop_lb.load()) {
            auto conn = lb.accept();
            if (!conn.has_value()) {
                std::this_thread::sleep_for(std::chrono::milliseconds(5));
                continue;
            }
            MessageHeader hdr{};
            std::vector<uint8_t> payload;
            if (!recv_frame(*conn, hdr, payload, MAX_CONTROL_PAYLOAD_LEN,
                            1000) ||
                static_cast<MsgType>(hdr.msg_type) != MsgType::HEARTBEAT) {
                continue;
            }
            HeartbeatRequest req;
            if (decode(payload.data(), payload.size(), req) &&
                req.node_id == "head-lb-test") {
                beats.fetch_add(1);
                (void)send_frame(*conn, MsgType::HEARTBEAT_ACK,
                                 encode(HeartbeatResponse{true, 100}), 1000);
            }
        }
    });

    dfg::net::HeartbeatConfig hb_cfg;
    hb_cfg.target_endpoint = "127.0.0.1:" + std::to_string(lb_port);
    hb_cfg.node_id = "head-lb-test";
    hb_cfg.interval_ms = 100;
    hb_cfg.io_timeout_ms = 1000;
    hb_cfg.max_backoff_ms = 200;

    dfg::net::HeartbeatClient hb(hb_cfg);
    hb.start();
    const bool got_beats = wait_until([&] { return beats.load() >= 2; }, 3000);
    hb.stop();
    hb.wait();

    stop_lb.store(true);
    lb_thread.join();
    lb.stop();

    assert_true(got_beats,
                "generic HeartbeatClient without register_fn must deliver "
                "continuous HEARTBEAT frames");
}

void test_chunk_late_head_restart_and_expiry(const fs::path& base) {
    const uint16_t head_port = reserve_ephemeral_port();

    dfg::storage::FileChunkStore store(base);
    dfg::cluster_server::ChunkServerConfig chunk_cfg;
    chunk_cfg.bind_host = "127.0.0.1";
    chunk_cfg.port = 0;
    chunk_cfg.node_id = "chunk-hb";
    chunk_cfg.advertise_host = "127.0.0.1";
    chunk_cfg.head_endpoint = "127.0.0.1:" + std::to_string(head_port);
    chunk_cfg.worker_threads = 2;
    chunk_cfg.heartbeat_enabled = true;
    chunk_cfg.heartbeat_interval_ms = 100;
    chunk_cfg.heartbeat_timeout_ms = 500;
    chunk_cfg.heartbeat_max_backoff_ms = 200;

    // 1. Start chunk server BEFORE head server exists.
    dfg::cluster_server::ChunkServer chunk(chunk_cfg, store);
    chunk.start();
    std::this_thread::sleep_for(std::chrono::milliseconds(150));

    auto make_head_cfg = [&]() {
        dfg::head_server::HeadServerConfig cfg;
        cfg.bind_host = "127.0.0.1";
        cfg.port = head_port;
        cfg.head_id = "head-hb";
        cfg.heartbeat_interval_ms = 100;
        cfg.node_heartbeat_timeout = std::chrono::milliseconds(400);
        return cfg;
    };

    // 2. Start head #1; chunk must auto-register via backoff retry.
    dfg::metadata::InMemoryMetadataStore meta1;
    dfg::head_server::HeadServer head1(make_head_cfg(), meta1);
    head1.start();
    const bool registered_first = wait_until(
        [&] {
            const auto nodes = meta1.list_chunk_servers();
            return nodes.size() == 1 && nodes[0].node_id == "chunk-hb";
        },
        3000);
    head1.stop();
    head1.wait();
    assert_true(registered_first,
                "chunk server must auto-register when head starts later");

    // 3. Restart head #2 with empty metadata; chunk must detect
    // HEARTBEAT_ACK(registered=false) and re-register automatically.
    dfg::metadata::InMemoryMetadataStore meta2;
    dfg::head_server::HeadServer head2(make_head_cfg(), meta2);
    head2.start();
    const bool reregistered = wait_until(
        [&] {
            const auto nodes = meta2.list_chunk_servers();
            return nodes.size() == 1 && nodes[0].node_id == "chunk-hb";
        },
        3000);
    assert_true(reregistered,
                "chunk server must re-register after head restart");

    // 4. Stop chunk server; verify shutdown is prompt and head expires node.
    const auto t0 = std::chrono::steady_clock::now();
    chunk.stop();
    chunk.wait();
    const auto stop_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                             std::chrono::steady_clock::now() - t0)
                             .count();
    assert_true(stop_ms < 1000, "chunk server stop/wait took too long: " +
                                    std::to_string(stop_ms) + "ms");

    const bool expired =
        wait_until([&] { return meta2.list_chunk_servers().empty(); }, 2000);
    head2.stop();
    head2.wait();
    assert_true(expired, "head must expire chunk server after heartbeats stop");
}

} // namespace

int main() {
    try {
        TempDirGuard tmp{fs::temp_directory_path() /
                         ("dfg_heartbeat_test_" + std::to_string(::getpid()))};
        fs::remove_all(tmp.path);
        fs::create_directories(tmp.path);

        test_metadata_heartbeat_expiry_and_read_order();
        test_generic_heartbeat_client_without_register_fn();
        test_chunk_late_head_restart_and_expiry(tmp.path / "chunk_hb");

        std::cout << "PASS: heartbeat_test\n";
        return 0;
    } catch (const std::exception& e) {
        std::cerr << "FAIL: " << e.what() << "\n";
        return 1;
    }
}
