#include "network/rpc/rpc_codec.hpp"
#include "network/rpc/rpc_frame.hpp"
#include "network/transport/tcp_transport.hpp"
#include "server/chunk_server/chunk_server.hpp"
#include "server/chunk_server/storage/chunk_store.hpp"
#include "utils/crypto/sha256.hpp"

#include <atomic>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <stdexcept>
#include <string>
#include <thread>
#include <unistd.h>
#include <vector>

namespace fs = std::filesystem;
using namespace dfg::protocol;
using dfg::storage::ChunkWriteStatus;
using dfg::storage::FileChunkStore;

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

std::vector<uint8_t> make_pattern(std::size_t len, uint8_t mul, uint8_t add) {
    std::vector<uint8_t> out(len);
    for (std::size_t i = 0; i < len; ++i) {
        out[i] = static_cast<uint8_t>((i * mul + add) & 0xFF);
    }
    return out;
}

std::vector<uint8_t> read_all(const fs::path& p) {
    std::ifstream ifs(p, std::ios::binary | std::ios::ate);
    assert_true(ifs.is_open(), "failed to open " + p.string());
    const auto sz = ifs.tellg();
    ifs.seekg(0, std::ios::beg);
    std::vector<uint8_t> buf(static_cast<std::size_t>(sz));
    if (sz > 0)
        ifs.read(reinterpret_cast<char*>(buf.data()), sz);
    return buf;
}

void write_all(const fs::path& p, const std::vector<uint8_t>& data) {
    std::ofstream ofs(p, std::ios::binary | std::ios::trunc);
    assert_true(ofs.is_open(), "failed to write " + p.string());
    if (!data.empty()) {
        ofs.write(reinterpret_cast<const char*>(data.data()),
                  static_cast<std::streamsize>(data.size()));
    }
}

std::vector<fs::path> list_quarantined_files(const fs::path& qdir) {
    std::vector<fs::path> files;
    std::error_code ec;
    if (!fs::exists(qdir, ec))
        return files;
    for (const auto& entry : fs::directory_iterator(qdir, ec)) {
        if (entry.is_regular_file())
            files.push_back(entry.path());
    }
    return files;
}

void seed_chunk(FileChunkStore& store,
                const dfg::crypto::Sha512Digest& file_hash,
                uint64_t chunk_index, const dfg::crypto::Sha256Digest& sha,
                const std::vector<uint8_t>& data) {
    auto w = store.begin_write(file_hash, chunk_index, sha, data.size(), false);
    assert_true(w != nullptr && w->append(data.data(), data.size()) &&
                    w->commit().status == ChunkWriteStatus::Accepted,
                "seed_chunk failed");
}

uint16_t get_unused_port() {
    dfg::net::TcpListener listener;
    listener.bind_and_listen("127.0.0.1", 0, 1);
    const uint16_t port = listener.local_port();
    listener.stop();
    return port;
}

ErrorCode send_repair_expect_error(uint16_t target_port,
                                   const RepairChunkRequest& req,
                                   const std::string& label) {
    auto conn = dfg::net::TcpConnector::connect("127.0.0.1", target_port, 2000);
    assert_true(send_frame(conn, MsgType::REPAIR_CHUNK, encode(req), 2000),
                label + ": send failed");
    MessageHeader hdr{};
    std::vector<uint8_t> payload;
    assert_true(recv_frame(conn, hdr, payload, MAX_CONTROL_PAYLOAD_LEN, 2000),
                label + ": recv failed");
    assert_true(static_cast<MsgType>(hdr.msg_type) == MsgType::ERROR_RESP,
                label + ": expected ERROR_RESP");
    ErrorPayload err;
    assert_true(decode(payload.data(), payload.size(), err),
                label + ": failed to decode ErrorPayload");
    return err.code;
}

void test_concurrent_repairs(const fs::path& base) {
    FileChunkStore store(base);
    const auto good = make_pattern(16384, 31, 5);
    const auto file_hash = dfg::crypto::sha512(good);
    const auto chunk_sha = dfg::crypto::sha256(good);
    seed_chunk(store, file_hash, 0, chunk_sha, good);

    auto bad = good;
    bad[100] ^= 0xAA;
    write_all(store.chunk_path(file_hash, 0), bad);

    constexpr int kThreads = 8;
    std::atomic<int> ready{0};
    std::atomic<bool> go{false};
    std::atomic<int> accepted{0};
    std::atomic<int> already_present{0};
    std::atomic<int> unexpected{0};

    std::vector<std::thread> workers;
    workers.reserve(kThreads);
    for (int i = 0; i < kThreads; ++i) {
        workers.emplace_back([&] {
            ready.fetch_add(1, std::memory_order_release);
            while (!go.load(std::memory_order_acquire)) {
                std::this_thread::yield();
            }
            auto w =
                store.begin_write(file_hash, 0, chunk_sha, good.size(), true);
            if (!w || !w->append(good.data(), good.size())) {
                unexpected.fetch_add(1);
                return;
            }
            const auto out = w->commit();
            if (out.status == ChunkWriteStatus::Accepted) {
                accepted.fetch_add(1);
            } else if (out.status == ChunkWriteStatus::AlreadyPresent) {
                already_present.fetch_add(1);
            } else {
                unexpected.fetch_add(1);
            }
        });
    }

    while (ready.load(std::memory_order_acquire) < kThreads) {
        std::this_thread::yield();
    }
    go.store(true, std::memory_order_release);
    for (auto& t : workers)
        t.join();

    assert_true(unexpected.load() == 0,
                "concurrent repair saw unexpected status");
    assert_true(accepted.load() == 1,
                "expected exactly 1 Accepted among concurrent repairs");
    assert_true(
        already_present.load() == kThreads - 1,
        "expected remaining concurrent repairs to return AlreadyPresent");
    const auto qfiles = list_quarantined_files(store.quarantine_dir());
    assert_true(qfiles.size() == 1,
                "concurrent repairs must quarantine the bad file exactly once");
    assert_true(read_all(qfiles[0]) == bad, "quarantined bytes mismatch");
    assert_true(read_all(store.chunk_path(file_hash, 0)) == good,
                "repaired bytes mismatch");
}

void test_size_edges_and_missing_quarantine_dir(const fs::path& base) {
    FileChunkStore store(base);
    const auto good = make_pattern(4096, 17, 3);
    const auto file_hash = dfg::crypto::sha512(good);
    const auto chunk_sha = dfg::crypto::sha256(good);
    seed_chunk(store, file_hash, 0, chunk_sha, good);

    auto bad = good;
    bad[0] ^= 0xFF;
    write_all(store.chunk_path(file_hash, 0), bad);

    // Undersized incoming repair must fail with SizeMismatch and not
    // quarantine.
    {
        auto w = store.begin_write(file_hash, 0, chunk_sha, good.size(), true);
        assert_true(w != nullptr && w->append(good.data(), good.size() - 1),
                    "undersized append failed");
        assert_true(w->commit().status == ChunkWriteStatus::SizeMismatch,
                    "expected SizeMismatch");
        assert_true(list_quarantined_files(store.quarantine_dir()).empty(),
                    "undersized repair quarantined");
        assert_true(read_all(store.chunk_path(file_hash, 0)) == bad,
                    "bad file modified on undersized repair");
    }

    // Oversized incoming repair append must be rejected without quarantining.
    {
        auto w = store.begin_write(file_hash, 0, chunk_sha, good.size(), true);
        assert_true(w != nullptr, "oversized begin_write failed");
        assert_true(!w->append(good.data(), good.size()) ||
                        !w->append(good.data(), 1),
                    "oversized append should fail");
        assert_true(w->commit().status == ChunkWriteStatus::IoError,
                    "expected IoError after failed append");
        assert_true(list_quarantined_files(store.quarantine_dir()).empty(),
                    "oversized repair quarantined");
        assert_true(read_all(store.chunk_path(file_hash, 0)) == bad,
                    "bad file modified on oversized repair");
    }

    // Empty (0-byte) corrupted file on disk with deleted .quarantine/ dir.
    write_all(store.chunk_path(file_hash, 0), {});
    fs::remove_all(store.quarantine_dir());
    {
        auto w = store.begin_write(file_hash, 0, chunk_sha, good.size(), true);
        assert_true(w != nullptr && w->append(good.data(), good.size()) &&
                        w->commit().status == ChunkWriteStatus::Accepted,
                    "repair over empty file with missing .quarantine/ failed");
        assert_true(read_all(store.chunk_path(file_hash, 0)) == good,
                    "empty-file repair bytes mismatch");
        const auto qfiles = list_quarantined_files(store.quarantine_dir());
        assert_true(
            qfiles.size() == 1 && read_all(qfiles[0]).empty(),
            "expected 0-byte quarantined file in recreated .quarantine/");
    }

    // Oversized corrupted file on disk (larger than expected_size).
    auto inflated = good;
    inflated.resize(good.size() + 256, 0xEE);
    write_all(store.chunk_path(file_hash, 0), inflated);
    {
        auto w = store.begin_write(file_hash, 0, chunk_sha, good.size(), true);
        assert_true(w != nullptr && w->append(good.data(), good.size()) &&
                        w->commit().status == ChunkWriteStatus::Accepted,
                    "repair over inflated file failed");
        assert_true(read_all(store.chunk_path(file_hash, 0)) == good,
                    "inflated-file repair bytes mismatch");
        assert_true(list_quarantined_files(store.quarantine_dir()).size() == 2,
                    "expected 2 quarantined files after inflated repair");
    }
}

void test_rpc_repair_failure_modes_and_missing_target(const fs::path& base) {
    FileChunkStore source_store(base / "source");
    FileChunkStore target_store(base / "target");

    const auto good = make_pattern(8192, 41, 13);
    const auto file_hash = dfg::crypto::sha512(good);
    const auto chunk_sha = dfg::crypto::sha256(good);
    seed_chunk(target_store, file_hash, 0, chunk_sha, good);

    auto bad = good;
    bad[17] ^= 0x3C;
    write_all(target_store.chunk_path(file_hash, 0), bad);

    dfg::cluster_server::ChunkServerConfig cfg;
    cfg.bind_host = "127.0.0.1";
    cfg.port = 0;
    cfg.advertise_host = "127.0.0.1";
    cfg.worker_threads = 2;
    cfg.max_chunk_size = 16384;

    auto src_cfg = cfg;
    src_cfg.node_id = "src";
    auto dst_cfg = cfg;
    dst_cfg.node_id = "dst";

    dfg::cluster_server::ChunkServer source_srv(src_cfg, source_store);
    dfg::cluster_server::ChunkServer target_srv(dst_cfg, target_store);
    source_srv.start();
    target_srv.start();

    try {
        // 1. Exceeds max_chunk_size -> SizeMismatch, no quarantine.
        assert_true(send_repair_expect_error(
                        target_srv.port(),
                        {file_hash, 0, chunk_sha, cfg.max_chunk_size + 1,
                         "127.0.0.1", source_srv.port()},
                        "oversize request") == ErrorCode::SizeMismatch,
                    "expected SizeMismatch for oversize REPAIR_CHUNK");

        // 2. Unreachable source port -> ReplicaFailure, no quarantine.
        assert_true(send_repair_expect_error(
                        target_srv.port(),
                        {file_hash, 0, chunk_sha, good.size(), "127.0.0.1",
                         get_unused_port()},
                        "unreachable source") == ErrorCode::ReplicaFailure,
                    "expected ReplicaFailure for unreachable source");

        // 3. Source does not have chunk -> ReplicaFailure, no quarantine.
        assert_true(send_repair_expect_error(
                        target_srv.port(),
                        {file_hash, 0, chunk_sha, good.size(), "127.0.0.1",
                         source_srv.port()},
                        "missing source chunk") == ErrorCode::ReplicaFailure,
                    "expected ReplicaFailure when source lacks chunk");

        // 4. Source serves corrupted bytes -> ChecksumMismatch, no quarantine.
        seed_chunk(source_store, file_hash, 0, chunk_sha, good);
        write_all(source_store.chunk_path(file_hash, 0), bad);
        assert_true(
            send_repair_expect_error(target_srv.port(),
                                     {file_hash, 0, chunk_sha, good.size(),
                                      "127.0.0.1", source_srv.port()},
                                     "corrupt source chunk") ==
                ErrorCode::ChecksumMismatch,
            "expected ChecksumMismatch when source serves corrupt bytes");

        assert_true(
            list_quarantined_files(target_store.quarantine_dir()).empty(),
            "failed RPC repairs must never quarantine local file");
        assert_true(read_all(target_store.chunk_path(file_hash, 0)) == bad,
                    "failed RPC repairs must leave local file intact");

        // 5. REPAIR_CHUNK when target has no local copy at all ->
        // CHUNK_ACCEPTED, 0 quarantined.
        const auto missing_data = make_pattern(2048, 7, 19);
        const auto missing_fh = dfg::crypto::sha512(missing_data);
        const auto missing_sha = dfg::crypto::sha256(missing_data);
        seed_chunk(source_store, missing_fh, 0, missing_sha, missing_data);

        auto conn = dfg::net::TcpConnector::connect("127.0.0.1",
                                                    target_srv.port(), 2000);
        const RepairChunkRequest req{missing_fh,  0,
                                     missing_sha, missing_data.size(),
                                     "127.0.0.1", source_srv.port()};
        assert_true(send_frame(conn, MsgType::REPAIR_CHUNK, encode(req), 2000),
                    "send missing repair failed");
        MessageHeader hdr{};
        std::vector<uint8_t> payload;
        assert_true(
            recv_frame(conn, hdr, payload, MAX_CONTROL_PAYLOAD_LEN, 2000) &&
                static_cast<MsgType>(hdr.msg_type) == MsgType::CHUNK_ACCEPTED,
            "expected CHUNK_ACCEPTED when repairing missing chunk");
        assert_true(read_all(target_store.chunk_path(missing_fh, 0)) ==
                        missing_data,
                    "repaired missing chunk bytes mismatch");
        assert_true(
            list_quarantined_files(target_store.quarantine_dir()).empty(),
            "repairing missing chunk must not quarantine anything");

        target_srv.stop();
        source_srv.stop();
    } catch (...) {
        target_srv.stop();
        source_srv.stop();
        throw;
    }
}

} // namespace

int main() {
    try {
        TempDirGuard tmp{
            fs::temp_directory_path() /
            ("dfg_chunk_repair_edge_" + std::to_string(::getpid()))};
        fs::remove_all(tmp.path);
        fs::create_directories(tmp.path);

        test_concurrent_repairs(tmp.path / "concurrent");
        test_size_edges_and_missing_quarantine_dir(tmp.path / "edges");
        test_rpc_repair_failure_modes_and_missing_target(tmp.path /
                                                         "rpc_failures");

        std::cout << "PASS: chunk repair edge, concurrency, and failure-mode "
                     "tests passed\n";
        return 0;
    } catch (const std::exception& e) {
        std::cerr << "FAIL: " << e.what() << "\n";
        return 1;
    }
}
