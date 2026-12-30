#include "network/rpc/rpc_codec.hpp"
#include "network/rpc/rpc_frame.hpp"
#include "network/transport/tcp_transport.hpp"
#include "server/chunk_server/chunk_server.hpp"
#include "server/chunk_server/storage/chunk_store.hpp"
#include "utils/crypto/sha256.hpp"

#include <cstdint>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <stdexcept>
#include <string>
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
    ofs.write(reinterpret_cast<const char*>(data.data()),
              static_cast<std::streamsize>(data.size()));
}

std::size_t count_quarantined_files(const fs::path& qdir) {
    std::size_t count = 0;
    std::error_code ec;
    if (!fs::exists(qdir, ec))
        return 0;
    for (const auto& entry : fs::directory_iterator(qdir, ec)) {
        if (entry.is_regular_file())
            ++count;
    }
    return count;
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

dfg::crypto::Sha256Digest sha256_of(const std::vector<uint8_t>& data) {
    return dfg::crypto::sha256(data);
}

dfg::crypto::Sha512Digest sha512_of(const std::vector<uint8_t>& data) {
    return dfg::crypto::sha512(data);
}

void write_chunk_expect(
    FileChunkStore& store, const dfg::crypto::Sha512Digest& file_hash,
    uint64_t chunk_index, const dfg::crypto::Sha256Digest& expected_sha256,
    uint64_t expected_size, const std::vector<uint8_t>& payload,
    bool quarantine_on_conflict, ChunkWriteStatus expected_status,
    const std::string& label) {
    auto writer = store.begin_write(file_hash, chunk_index, expected_sha256,
                                    expected_size, quarantine_on_conflict);
    assert_true(writer != nullptr, label + ": begin_write failed");
    assert_true(writer->append(payload.data(), payload.size()),
                label + ": append failed");
    const auto outcome = writer->commit();
    assert_true(outcome.status == expected_status,
                label + ": unexpected status " +
                    std::to_string(static_cast<int>(outcome.status)) + " (" +
                    outcome.error_message + ")");
}

std::vector<uint8_t>
download_chunk_rpc(uint16_t port, const dfg::crypto::Sha512Digest& file_hash,
                   uint64_t chunk_index) {
    auto conn = dfg::net::TcpConnector::connect("127.0.0.1", port, 2000);
    assert_true(send_frame(conn, MsgType::DOWNLOAD_CHUNK,
                           encode(DownloadChunkRequest{file_hash, chunk_index}),
                           2000),
                "send DOWNLOAD_CHUNK failed");
    MessageHeader hdr{};
    std::vector<uint8_t> payload;
    assert_true(recv_frame(conn, hdr, payload, 1024 * 1024, 2000),
                "recv DOWNLOAD_RESP failed");
    assert_true(static_cast<MsgType>(hdr.msg_type) == MsgType::DOWNLOAD_RESP,
                "expected DOWNLOAD_RESP");
    ByteReader r(payload.data(), payload.size());
    uint64_t chunk_len = 0;
    assert_true(r.read_u64(chunk_len) &&
                    chunk_len == payload.size() - DOWNLOAD_RESP_PREFIX_SIZE,
                "invalid DOWNLOAD_RESP length");
    return std::vector<uint8_t>(payload.begin() + DOWNLOAD_RESP_PREFIX_SIZE,
                                payload.end());
}

void test_storage_quarantine_and_conflict(const fs::path& base) {
    FileChunkStore store(base);

    std::vector<uint8_t> good(4096);
    for (std::size_t i = 0; i < good.size(); ++i)
        good[i] = static_cast<uint8_t>((i * 29 + 7) & 0xFF);
    const auto file_hash = sha512_of(good);
    const auto chunk_sha = sha256_of(good);

    write_chunk_expect(store, file_hash, 0, chunk_sha, good.size(), good,
                       /*quarantine_on_conflict=*/false,
                       ChunkWriteStatus::Accepted, "initial write");

    // Corrupt chunk bytes on disk (bit-flip).
    std::vector<uint8_t> bad = good;
    bad[0] ^= 0xFF;
    bad[1024] ^= 0x5A;
    write_all(store.chunk_path(file_hash, 0), bad);

    // Normal write (no quarantine) must still return Conflict and leave bad
    // copy in place.
    write_chunk_expect(store, file_hash, 0, chunk_sha, good.size(), good,
                       /*quarantine_on_conflict=*/false,
                       ChunkWriteStatus::Conflict, "normal write over corrupt");
    assert_true(count_quarantined_files(store.quarantine_dir()) == 0,
                "normal write must not quarantine");
    assert_true(read_all(store.chunk_path(file_hash, 0)) == bad,
                "bad file should remain before repair");

    // Repair write with corrupted incoming bytes must fail without quarantining
    // existing file.
    write_chunk_expect(store, file_hash, 0, chunk_sha, good.size(), bad,
                       /*quarantine_on_conflict=*/true,
                       ChunkWriteStatus::ChecksumMismatch,
                       "bad repair payload");
    assert_true(count_quarantined_files(store.quarantine_dir()) == 0,
                "failed incoming repair must not quarantine existing file");

    // Valid repair write must quarantine bad copy and publish good replacement.
    write_chunk_expect(store, file_hash, 0, chunk_sha, good.size(), good,
                       /*quarantine_on_conflict=*/true,
                       ChunkWriteStatus::Accepted, "repair bit-flip");
    assert_true(read_all(store.chunk_path(file_hash, 0)) == good,
                "repaired chunk bytes mismatch");
    const auto qfiles = list_quarantined_files(store.quarantine_dir());
    assert_true(qfiles.size() == 1, "expected exactly 1 quarantined file");
    assert_true(read_all(qfiles[0]) == bad,
                "quarantined copy does not match corrupted bytes");

    // Repeat repair when already valid returns AlreadyPresent and creates no
    // new quarantine file.
    write_chunk_expect(store, file_hash, 0, chunk_sha, good.size(), good,
                       /*quarantine_on_conflict=*/true,
                       ChunkWriteStatus::AlreadyPresent, "repeat valid repair");
    assert_true(count_quarantined_files(store.quarantine_dir()) == 1,
                "AlreadyPresent must not quarantine healthy file");

    // Also cover size corruption (truncated file).
    std::vector<uint8_t> truncated(good.begin(), good.begin() + 128);
    write_all(store.chunk_path(file_hash, 0), truncated);
    write_chunk_expect(store, file_hash, 0, chunk_sha, good.size(), good,
                       /*quarantine_on_conflict=*/true,
                       ChunkWriteStatus::Accepted, "repair truncated");
    assert_true(read_all(store.chunk_path(file_hash, 0)) == good,
                "truncated repair bytes mismatch");
    assert_true(count_quarantined_files(store.quarantine_dir()) == 2,
                "expected 2 quarantined files after truncation repair");
}

void test_rpc_repair_over_corrupt_chunk(const fs::path& base) {
    FileChunkStore source_store(base / "source");
    FileChunkStore target_store(base / "target");

    std::vector<uint8_t> good(8192);
    for (std::size_t i = 0; i < good.size(); ++i)
        good[i] = static_cast<uint8_t>((i * 53 + 11) & 0xFF);
    const auto file_hash = sha512_of(good);
    const auto chunk_sha = sha256_of(good);

    write_chunk_expect(source_store, file_hash, 0, chunk_sha, good.size(), good,
                       false, ChunkWriteStatus::Accepted, "seed source");
    write_chunk_expect(target_store, file_hash, 0, chunk_sha, good.size(), good,
                       false, ChunkWriteStatus::Accepted, "seed target");

    // Corrupt target chunk on disk.
    std::vector<uint8_t> bad = good;
    bad[42] ^= 0xA5;
    write_all(target_store.chunk_path(file_hash, 0), bad);

    dfg::cluster_server::ChunkServerConfig src_cfg;
    src_cfg.bind_host = "127.0.0.1";
    src_cfg.port = 0;
    src_cfg.node_id = "src";
    src_cfg.advertise_host = "127.0.0.1";
    src_cfg.worker_threads = 2;

    dfg::cluster_server::ChunkServerConfig dst_cfg = src_cfg;
    dst_cfg.node_id = "dst";

    dfg::cluster_server::ChunkServer source_srv(src_cfg, source_store);
    dfg::cluster_server::ChunkServer target_srv(dst_cfg, target_store);
    source_srv.start();
    target_srv.start();

    try {
        // 1. CHUNK_REPLICATION over corrupted chunk must return
        // ErrorCode::Conflict.
        {
            auto conn = dfg::net::TcpConnector::connect(
                "127.0.0.1", target_srv.port(), 2000);
            const ChunkReplicationPrefix prefix{file_hash, 0, chunk_sha,
                                                good.size(), good.size()};
            const auto pbytes = encode_prefix(prefix);
            const auto hbytes = encode_header(
                make_header(MsgType::CHUNK_REPLICATION,
                            CHUNK_REPLICATION_PREFIX_SIZE + good.size()));
            assert_true(conn.send_all(hbytes.data(), hbytes.size(), 2000) &&
                            conn.send_all(pbytes.data(), pbytes.size(), 2000) &&
                            conn.send_all(good.data(), good.size(), 2000),
                        "send CHUNK_REPLICATION failed");
            MessageHeader resp_hdr{};
            std::vector<uint8_t> resp_payload;
            assert_true(recv_frame(conn, resp_hdr, resp_payload,
                                   MAX_CONTROL_PAYLOAD_LEN, 2000),
                        "recv CHUNK_REPLICATION resp failed");
            assert_true(static_cast<MsgType>(resp_hdr.msg_type) ==
                            MsgType::ERROR_RESP,
                        "expected ERROR_RESP from CHUNK_REPLICATION over "
                        "corrupt chunk");
            ErrorPayload err;
            assert_true(decode(resp_payload.data(), resp_payload.size(), err) &&
                            err.code == ErrorCode::Conflict,
                        "expected ErrorCode::Conflict from CHUNK_REPLICATION");
        }

        // 2. REPAIR_CHUNK must quarantine bad file and reply CHUNK_ACCEPTED.
        {
            auto conn = dfg::net::TcpConnector::connect(
                "127.0.0.1", target_srv.port(), 2000);
            const RepairChunkRequest req{file_hash,   0,
                                         chunk_sha,   good.size(),
                                         "127.0.0.1", source_srv.port()};
            assert_true(
                send_frame(conn, MsgType::REPAIR_CHUNK, encode(req), 2000),
                "send REPAIR_CHUNK failed");
            MessageHeader resp_hdr{};
            std::vector<uint8_t> resp_payload;
            assert_true(recv_frame(conn, resp_hdr, resp_payload,
                                   MAX_CONTROL_PAYLOAD_LEN, 2000),
                        "recv REPAIR_CHUNK resp failed");
            assert_true(static_cast<MsgType>(resp_hdr.msg_type) ==
                            MsgType::CHUNK_ACCEPTED,
                        "expected CHUNK_ACCEPTED from REPAIR_CHUNK");
            ChunkAckPayload ack;
            assert_true(decode(resp_payload.data(), resp_payload.size(), ack) &&
                            ack.verified_sha256 == chunk_sha,
                        "invalid ChunkAckPayload from REPAIR_CHUNK");
        }

        assert_true(count_quarantined_files(target_store.quarantine_dir()) == 1,
                    "expected 1 quarantined file on target after RPC repair");
        assert_true(download_chunk_rpc(target_srv.port(), file_hash, 0) == good,
                    "DOWNLOAD_CHUNK after repair did not return good bytes");

        // 3. Repeating REPAIR_CHUNK on healthy chunk returns
        // CHUNK_ALREADY_PRESENT.
        {
            auto conn = dfg::net::TcpConnector::connect(
                "127.0.0.1", target_srv.port(), 2000);
            const RepairChunkRequest req{file_hash,   0,
                                         chunk_sha,   good.size(),
                                         "127.0.0.1", source_srv.port()};
            assert_true(
                send_frame(conn, MsgType::REPAIR_CHUNK, encode(req), 2000),
                "send repeat REPAIR_CHUNK failed");
            MessageHeader resp_hdr{};
            std::vector<uint8_t> resp_payload;
            assert_true(recv_frame(conn, resp_hdr, resp_payload,
                                   MAX_CONTROL_PAYLOAD_LEN, 2000),
                        "recv repeat REPAIR_CHUNK resp failed");
            assert_true(
                static_cast<MsgType>(resp_hdr.msg_type) ==
                    MsgType::CHUNK_ALREADY_PRESENT,
                "expected CHUNK_ALREADY_PRESENT on repeat REPAIR_CHUNK");
        }
        assert_true(count_quarantined_files(target_store.quarantine_dir()) == 1,
                    "repeat REPAIR_CHUNK must not add quarantine files");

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
        TempDirGuard tmp{fs::temp_directory_path() /
                         ("dfg_chunk_repair_" + std::to_string(::getpid()))};
        fs::remove_all(tmp.path);
        fs::create_directories(tmp.path);

        test_storage_quarantine_and_conflict(tmp.path / "unit_store");
        test_rpc_repair_over_corrupt_chunk(tmp.path / "rpc");

        std::cout << "PASS: chunk repair quarantines corrupted files while "
                     "preserving no-replace Conflict on replication\n";
        return 0;
    } catch (const std::exception& e) {
        std::cerr << "FAIL: " << e.what() << "\n";
        return 1;
    }
}
