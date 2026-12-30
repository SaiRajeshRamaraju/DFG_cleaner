#include "client/transfer/chunk_transfer.hpp"
#include "client/transfer/file_hasher.hpp"
#include "network/rpc/rpc_codec.hpp"
#include "network/rpc/rpc_frame.hpp"
#include "network/transport/tcp_transport.hpp"
#include "network/transport/zero_copy.hpp"
#include "server/chunk_server/chunk_server.hpp"
#include "server/chunk_server/storage/chunk_store.hpp"
#include "server/head_server/handlers/control_rpc_handler.hpp"
#include "server/head_server/workers/file_verifier.hpp"
#include "server/head_server/head_server.hpp"
#include "server/head_server/metadata/in_memory_metadata_store.hpp"
#include "utils/config/json.hpp"
#include "utils/crypto/sha256.hpp"

#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstring>
#include <fcntl.h>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <stdexcept>
#include <string>
#include <sys/socket.h>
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

std::vector<uint8_t> make_pattern(std::size_t len, uint8_t mul, uint8_t add) {
    std::vector<uint8_t> out(len);
    for (std::size_t i = 0; i < len; ++i)
        out[i] = static_cast<uint8_t>((i * mul + add) & 0xFF);
    return out;
}

void write_bytes(const fs::path& p, const std::vector<uint8_t>& data) {
    fs::create_directories(p.parent_path());
    std::ofstream ofs(p, std::ios::binary | std::ios::trunc);
    assert_true(ofs.is_open(), "failed to write " + p.string());
    if (!data.empty()) {
        ofs.write(reinterpret_cast<const char*>(data.data()),
                  static_cast<std::streamsize>(data.size()));
    }
}

void seed_chunk(dfg::storage::FileChunkStore& store,
                const Sha512Digest& file_hash, uint64_t idx,
                const Sha256Digest& sha, const std::vector<uint8_t>& data) {
    auto w = store.begin_write(file_hash, idx, sha, data.size(), false);
    assert_true(w != nullptr && w->append(data.data(), data.size()) &&
                    w->commit().status ==
                        dfg::storage::ChunkWriteStatus::Accepted,
                "seed_chunk failed");
}

void test_metadata_lifecycle_and_abort_verification() {
    dfg::metadata::InMemoryMetadataStore store;

    // 1. REGISTER_NODE rejects empty host instead of lying accepted=true.
    dfg::head_server::ControlRpcConfig cfg;
    cfg.head_id = "head-test";
    cfg.chunk_size_bytes = 4096;
    cfg.verification_lease = std::chrono::seconds(300);

    bool allow_enqueue = false;
    int enqueued_count = 0;
    dfg::head_server::ControlRpcHandler rpc(cfg, store,
                                            [&](const Sha512Digest&) {
                                                if (!allow_enqueue)
                                                    return false;
                                                ++enqueued_count;
                                                return true;
                                            });

    const auto bad_node_res = rpc.handle(
        MsgType::REGISTER_NODE, encode(RegisterNodeRequest{"n1", "", 9101}));
    assert_true(bad_node_res.msg_type == MsgType::ERROR_RESP,
                "REGISTER_NODE with empty host must return ERROR_RESP");

    store.register_chunk_server({"n1", "127.0.0.1", 9101});

    // 2. COMPLETE_UPLOAD rolls back Verifying state when verify queue is full.
    const auto data = make_pattern(1024, 13, 5);
    const auto fh = dfg::crypto::sha512(data);
    const auto ch = dfg::crypto::sha256(data);

    assert_true(
        store
            .register_upload({"a.bin", data.size(), fh, 1, 4096,
                              HashAlgorithm::Sha512, HashAlgorithm::Sha256},
                             "head-test")
            .ok,
        "register a.bin failed");
    assert_true(store.register_manifest_part({fh, 0, {ch}}).ok,
                "manifest part failed");
    assert_true(store.finalize_manifest(fh).ok, "finalize manifest failed");
    assert_true(store.record_replica_accepted(fh, 0, "n1", 1).chunk_accepted,
                "record replica failed");

    const auto busy_res =
        rpc.handle(MsgType::COMPLETE_UPLOAD, encode(CompleteUploadRequest{fh}));
    assert_true(busy_res.msg_type == MsgType::SERVER_BUSY,
                "expected SERVER_BUSY when verify queue is full");
    const auto st_after_busy = store.get_upload_status(fh);
    assert_true(st_after_busy.has_value() &&
                    st_after_busy->state == ContentState::Uploading,
                "verify queue full must roll back Verifying state");

    allow_enqueue = true;
    const auto start_res =
        rpc.handle(MsgType::COMPLETE_UPLOAD, encode(CompleteUploadRequest{fh}));
    assert_true(start_res.msg_type == MsgType::COMPLETE_UPLOAD_ACK &&
                    enqueued_count == 1,
                "retry COMPLETE_UPLOAD should enqueue verification");

    // 3. Deleting last alias during Verifying must end in GcEligible on commit.
    const auto del_res = store.delete_filename("a.bin");
    assert_true(del_res.found && !del_res.gc_eligible,
                "delete during Verifying should wait for verifier");
    assert_true(store.commit_verified_content(fh, "head-test"),
                "commit_verified_content failed");
    const auto st_gc = store.get_upload_status(fh);
    assert_true(st_gc.has_value() && st_gc->state == ContentState::GcEligible,
                "0-alias content must become GcEligible on commit");

    // 4. GcEligible content rejects new aliases, manifest updates, chunk plans,
    // replica acceptances, and verification.
    assert_true(
        !store
             .register_upload({"b.bin", data.size(), fh, 1, 4096,
                               HashAlgorithm::Sha512, HashAlgorithm::Sha256},
                              "head-test")
             .ok,
        "register_upload must reject GcEligible content");
    assert_true(!store.register_manifest_part({fh, 0, {ch}}).ok,
                "register_manifest_part must reject GcEligible content");
    assert_true(!store.finalize_manifest(fh).ok,
                "finalize_manifest must reject GcEligible content");
    assert_true(!store.record_replica_accepted(fh, 0, "n1", 1).ok,
                "record_replica_accepted must reject GcEligible content");
    assert_true(!store.get_chunk_transfer_plan(fh, 0, 1).ok,
                "get_chunk_transfer_plan must reject GcEligible content");
    assert_true(
        store.begin_verification(fh, "head-test", std::chrono::seconds(60))
                .status == dfg::metadata::BeginVerificationStatus::NotReady,
        "begin_verification must reject GcEligible content");

    // 5. VerificationFailed rejects new WaitingForContent alias.
    const auto data2 = make_pattern(512, 19, 3);
    const auto fh2 = dfg::crypto::sha512(data2);
    const auto ch2 = dfg::crypto::sha256(data2);
    assert_true(
        store
            .register_upload({"fail.bin", data2.size(), fh2, 1, 4096,
                              HashAlgorithm::Sha512, HashAlgorithm::Sha256},
                             "head-test")
            .ok,
        "register fail.bin");
    assert_true(store.register_manifest_part({fh2, 0, {ch2}}).ok,
                "manifest fail.bin");
    assert_true(store.finalize_manifest(fh2).ok, "finalize fail.bin");
    assert_true(store.record_replica_accepted(fh2, 0, "n1", 1).chunk_accepted,
                "accept fail.bin");
    assert_true(
        store.begin_verification(fh2, "head-test", std::chrono::seconds(60))
                .status == dfg::metadata::BeginVerificationStatus::Started,
        "begin_verification fail.bin");
    assert_true(store.mark_verification_failed(fh2, "head-test", "bad hash"),
                "mark_verification_failed");
    assert_true(
        !store
             .register_upload({"wait.bin", data2.size(), fh2, 1, 4096,
                               HashAlgorithm::Sha512, HashAlgorithm::Sha256},
                              "head-test")
             .ok,
        "register_upload must reject VerificationFailed content");

    // 6. Idempotent record_replica_accepted on already-accepted chunk during
    // Verifying / Committed succeeds without mutating state.
    const auto data3 = make_pattern(256, 7, 11);
    const auto fh3 = dfg::crypto::sha512(data3);
    const auto ch3 = dfg::crypto::sha256(data3);
    assert_true(
        store
            .register_upload({"ok.bin", data3.size(), fh3, 1, 4096,
                              HashAlgorithm::Sha512, HashAlgorithm::Sha256},
                             "head-test")
            .ok,
        "register ok.bin");
    assert_true(store.register_manifest_part({fh3, 0, {ch3}}).ok,
                "manifest ok.bin");
    assert_true(store.finalize_manifest(fh3).ok, "finalize ok.bin");
    assert_true(store.record_replica_accepted(fh3, 0, "n1", 1).chunk_accepted,
                "accept ok.bin");
    assert_true(
        store.begin_verification(fh3, "head-test", std::chrono::seconds(60))
                .status == dfg::metadata::BeginVerificationStatus::Started,
        "begin ok.bin");
    assert_true(store.record_replica_accepted(fh3, 0, "n1", 1).ok,
                "idempotent record_replica_accepted during Verifying");
    assert_true(store.commit_verified_content(fh3, "head-test"),
                "commit ok.bin");
    assert_true(store.record_replica_accepted(fh3, 0, "n1", 1).ok,
                "idempotent record_replica_accepted during Committed");
}

void test_file_verifier_replica_fallback(const fs::path& base) {
    const auto c0 = make_pattern(4096, 23, 1);
    const auto c1 = make_pattern(2048, 29, 7);
    std::vector<uint8_t> full;
    full.insert(full.end(), c0.begin(), c0.end());
    full.insert(full.end(), c1.begin(), c1.end());
    const auto fh = dfg::crypto::sha512(full);
    const auto h0 = dfg::crypto::sha256(c0);
    const auto h1 = dfg::crypto::sha256(c1);

    dfg::storage::FileChunkStore s0(base / "s0");
    dfg::storage::FileChunkStore s1(base / "s1");
    dfg::storage::FileChunkStore s2(base / "s2");

    seed_chunk(s0, fh, 0, h0, c0);
    seed_chunk(s0, fh, 1, h1, c1);
    seed_chunk(s1, fh, 0, h0, c0);
    seed_chunk(s1, fh, 1, h1, c1);
    seed_chunk(s2, fh, 0, h0, c0);
    seed_chunk(s2, fh, 1, h1, c1);

    // Corrupt chunk 0 on s0 and s1, and chunk 1 on s1 and s2 so only s2 has
    // good chunk 0 and only s0 has good chunk 1.
    auto bad0 = c0;
    bad0[0] ^= 0xFF;
    auto bad1 = c1;
    bad1[0] ^= 0xAA;
    write_bytes(s0.chunk_path(fh, 0), bad0);
    write_bytes(s1.chunk_path(fh, 0), bad0);
    write_bytes(s1.chunk_path(fh, 1), bad1);
    write_bytes(s2.chunk_path(fh, 1), bad1);

    dfg::cluster_server::ChunkServerConfig cfg;
    cfg.bind_host = "127.0.0.1";
    cfg.port = 0;
    cfg.advertise_host = "127.0.0.1";
    cfg.worker_threads = 2;
    auto c0_cfg = cfg;
    c0_cfg.node_id = "n0";
    auto c1_cfg = cfg;
    c1_cfg.node_id = "n1";
    auto c2_cfg = cfg;
    c2_cfg.node_id = "n2";

    dfg::cluster_server::ChunkServer srv0(c0_cfg, s0);
    dfg::cluster_server::ChunkServer srv1(c1_cfg, s1);
    dfg::cluster_server::ChunkServer srv2(c2_cfg, s2);
    srv0.start();
    srv1.start();
    srv2.start();

    try {
        dfg::metadata::InMemoryMetadataStore meta;
        meta.register_chunk_server({"n0", "127.0.0.1", srv0.port()});
        meta.register_chunk_server({"n1", "127.0.0.1", srv1.port()});
        meta.register_chunk_server({"n2", "127.0.0.1", srv2.port()});
        assert_true(
            meta.register_upload({"multi.bin", full.size(), fh, 2, 4096,
                                  HashAlgorithm::Sha512, HashAlgorithm::Sha256},
                                 "h1")
                .ok,
            "register multi.bin");
        assert_true(meta.register_manifest_part({fh, 0, {h0, h1}}).ok,
                    "manifest multi.bin");
        assert_true(meta.finalize_manifest(fh).ok, "finalize multi.bin");
        for (const char* nid : {"n0", "n1", "n2"}) {
            assert_true(meta.record_replica_accepted(fh, 0, nid, 3).ok,
                        "accept c0");
            assert_true(meta.record_replica_accepted(fh, 1, nid, 3).ok,
                        "accept c1");
        }
        assert_true(meta.begin_verification(fh, "h1", std::chrono::seconds(60))
                            .status ==
                        dfg::metadata::BeginVerificationStatus::Started,
                    "begin verify multi.bin");

        dfg::head_server::verify_uploaded_file(fh, "h1", meta, 5000);
        const auto st = meta.get_upload_status(fh);
        assert_true(st.has_value() && st->state == ContentState::Committed,
                    "verifier must fall back across all 3 replicas without "
                    "poisoning SHA-512 (got state=" +
                        (st ? content_state_str(st->state) : "none") +
                        ", msg=" + (st ? st->message : "") + ")");

        // Also verify client download_chunk_from_replica retry leaves caller's
        // SHA-512 intact.
        const fs::path out_file = base / "dl.bin";
        const int out_fd = ::open(
            out_file.c_str(), O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, 0644);
        assert_true(out_fd >= 0, "open dl.bin");
        dfg::crypto::IncrementalHasher dl_sha512(
            dfg::crypto::HashAlgorithm::Sha512);
        ChunkLocationInfo loc0{0, c0.size(), h0, {}};
        ChunkLocationInfo loc1{1, c1.size(), h1, {}};
        std::string err;
        assert_true(!dfg::client::download_chunk_from_replica(
                        {"n0", "127.0.0.1", srv0.port()}, fh, loc0, out_fd,
                        dl_sha512, 5000, err),
                    "corrupt replica 0 must fail");
        assert_true(::lseek(out_fd, 0, SEEK_SET) == 0 &&
                        ::ftruncate(out_fd, 0) == 0,
                    "rewind dl.bin");
        assert_true(dfg::client::download_chunk_from_replica(
                        {"n2", "127.0.0.1", srv2.port()}, fh, loc0, out_fd,
                        dl_sha512, 5000, err),
                    "healthy replica 2 must succeed for chunk 0");
        assert_true(!dfg::client::download_chunk_from_replica(
                        {"n1", "127.0.0.1", srv1.port()}, fh, loc1, out_fd,
                        dl_sha512, 5000, err),
                    "corrupt replica 1 must fail for chunk 1");
        assert_true(::lseek(out_fd, static_cast<off_t>(c0.size()), SEEK_SET) ==
                            static_cast<off_t>(c0.size()) &&
                        ::ftruncate(out_fd, static_cast<off_t>(c0.size())) == 0,
                    "rewind chunk 1");
        assert_true(dfg::client::download_chunk_from_replica(
                        {"n0", "127.0.0.1", srv0.port()}, fh, loc1, out_fd,
                        dl_sha512, 5000, err),
                    "healthy replica 0 must succeed for chunk 1");
        ::close(out_fd);
        const auto got = dl_sha512.finalize();
        assert_true(got.size() == fh.size() &&
                        std::memcmp(got.data(), fh.data(), fh.size()) == 0,
                    "client whole-file SHA-512 must match after failed replica "
                    "retries");

        srv0.stop();
        srv1.stop();
        srv2.stop();
    } catch (...) {
        srv0.stop();
        srv1.stop();
        srv2.stop();
        throw;
    }
}

void test_chunk_store_edges_and_concurrent_remove(const fs::path& base) {
    // 1. Orphaned .tmp file is swept on startup.
    fs::create_directories(base / ".tmp");
    const fs::path stale_tmp = base / ".tmp" / "99999_0.tmp";
    write_bytes(stale_tmp, {1, 2, 3});
    dfg::storage::FileChunkStore store(base);
    assert_true(!fs::exists(stale_tmp),
                "stale .tmp file must be swept on FileChunkStore startup");

    // 2. Concurrent commit() and remove() across many chunks never fail with
    // ENOENT or crash.
    const auto payload = make_pattern(4096, 11, 2);
    const auto fh = dfg::crypto::sha512(payload);
    const auto ch = dfg::crypto::sha256(payload);
    std::atomic<int> errors{0};

    std::thread writer([&] {
        for (uint64_t i = 0; i < 64; ++i) {
            auto w = store.begin_write(fh, i % 4, ch, payload.size(), false);
            if (!w || !w->append(payload.data(), payload.size())) {
                errors.fetch_add(1);
                return;
            }
            const auto out = w->commit();
            if (out.status != dfg::storage::ChunkWriteStatus::Accepted &&
                out.status != dfg::storage::ChunkWriteStatus::AlreadyPresent) {
                errors.fetch_add(1);
                return;
            }
        }
    });
    std::thread remover([&] {
        for (uint64_t i = 0; i < 64; ++i) {
            if (!store.remove(fh, i % 4)) {
                errors.fetch_add(1);
                return;
            }
        }
    });
    writer.join();
    remover.join();
    assert_true(errors.load() == 0,
                "concurrent commit() and remove() must not race into errors");
}

void test_codec_json_hasher_guards(const fs::path& base) {
    // Header flags must be 0.
    MessageHeader hdr = make_header(MsgType::PING, 0, /*flags=*/1);
    assert_true(!validate_header(hdr),
                "validate_header must reject non-zero flags");

    // Invalid ErrorCode rejected.
    ByteWriter ew;
    ew.write_u16(999);
    ew.write_string("bad");
    const auto ebuf = ew.take();
    ErrorPayload ep;
    assert_true(!decode(ebuf.data(), ebuf.size(), ep),
                "decode(ErrorPayload) must reject unknown ErrorCode");

    // Invalid HashAlgorithm rejected.
    RegisterUploadRequest reg{"f.bin",
                              10,
                              {},
                              1,
                              16,
                              static_cast<HashAlgorithm>(99),
                              HashAlgorithm::Sha256};
    const auto rbuf = encode(reg);
    RegisterUploadRequest decoded_reg;
    assert_true(
        !decode(rbuf.data(), rbuf.size(), decoded_reg),
        "decode(RegisterUploadRequest) must reject invalid HashAlgorithm");

    // JSON lone low surrogate and overflowing exponent rejected.
    bool threw_surrogate = false;
    try {
        (void)dfg::config::parse_json(R"("\uDC00")");
    } catch (const std::runtime_error&) {
        threw_surrogate = true;
    }
    assert_true(threw_surrogate, "parse_json must reject lone low surrogate");

    bool threw_overflow = false;
    try {
        (void)dfg::config::parse_json("1e9999");
    } catch (const std::runtime_error&) {
        threw_overflow = true;
    }
    assert_true(threw_overflow, "parse_json must reject overflowing exponent");

    // file_hasher rejects chunk_size == 0.
    const fs::path fpath = base / "hash.bin";
    write_bytes(fpath, {1, 2, 3, 4});
    uint64_t fsz = 0;
    Sha512Digest fh{};
    std::vector<Sha256Digest> chs;
    std::string err;
    assert_true(
        !dfg::client::compute_file_hashes(fpath.string(), 0, fsz, fh, chs, err),
        "compute_file_hashes must reject chunk_size == 0");
}

void test_splice_to_replicas_fanout() {
    auto make_pair = []() {
        int fds[2]{-1, -1};
        assert_true(::socketpair(AF_UNIX,
                                 SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0,
                                 fds) == 0,
                    "socketpair failed");
        return std::pair<int, int>(fds[0], fds[1]);
    };

    const auto src = make_pair();
    const auto r0 = make_pair();
    const auto r1 = make_pair();

    const std::size_t total = 200000;
    const auto data = make_pattern(total, 37, 13);

    std::vector<uint8_t> got0(total), got1(total);
    std::atomic<bool> read_ok{true};
    std::atomic<bool> send_ok{true};

    auto reader = [&](int fd, std::vector<uint8_t>& out) {
        dfg::net::TcpStream s((dfg::net::Socket(fd)));
        if (!s.recv_exact(out.data(), out.size(), 5000))
            read_ok.store(false);
    };
    std::thread t0(reader, r0.second, std::ref(got0));
    std::thread t1(reader, r1.second, std::ref(got1));
    std::thread sender([&] {
        dfg::net::TcpStream s((dfg::net::Socket(src.first)));
        // Feed small segments to exercise multi-buffer pipe/tee paths.
        std::size_t off = 0;
        while (off < data.size()) {
            const std::size_t step =
                std::min<std::size_t>(1000, data.size() - off);
            if (!s.send_all(data.data() + off, step, 5000)) {
                send_ok.store(false);
                return;
            }
            off += step;
        }
    });

    const auto res = dfg::net::splice_to_replicas(
        src.second, {r0.first, -1, r1.first}, total, 5000);
    ::close(src.second);
    ::close(r0.first);
    ::close(r1.first);
    sender.join();
    t0.join();
    t1.join();

    assert_true(send_ok.load() && read_ok.load(), "socketpair I/O failed");
    assert_true(res.source_ok && res.bytes_read == total,
                "splice_to_replicas source bytes mismatch");
    assert_true(res.replica_ok.size() == 3 && res.replica_ok[0] &&
                    !res.replica_ok[1] && res.replica_ok[2],
                "splice_to_replicas replica_ok flags mismatch");
    assert_true(got0 == data && got1 == data,
                "splice_to_replicas output bytes mismatch");
}

void test_head_server_invalid_frame_closes_cleanly() {
    dfg::metadata::InMemoryMetadataStore meta;
    dfg::head_server::HeadServerConfig cfg;
    cfg.bind_host = "127.0.0.1";
    cfg.port = 0;
    cfg.head_id = "head-inv";
    dfg::head_server::HeadServer srv(cfg, meta);
    srv.start();
    try {
        auto conn =
            dfg::net::TcpConnector::connect("127.0.0.1", srv.port(), 2000);
        const uint8_t garbage[16] = {0xDE, 0xAD, 0xBE, 0xEF};
        assert_true(conn.send_all(garbage, sizeof(garbage), 2000),
                    "send garbage failed");
        MessageHeader hdr{};
        std::vector<uint8_t> payload;
        assert_true(
            recv_frame(conn, hdr, payload, MAX_CONTROL_PAYLOAD_LEN, 2000) &&
                static_cast<MsgType>(hdr.msg_type) == MsgType::ERROR_RESP,
            "expected ERROR_RESP on invalid frame");
        uint8_t extra = 0;
        assert_true(!conn.recv_exact(&extra, 1, 1000),
                    "server must close connection after invalid frame");
        srv.stop();
        srv.wait();
    } catch (...) {
        srv.stop();
        srv.wait();
        throw;
    }
}

} // namespace

int main() {
    try {
        TempDirGuard tmp{fs::temp_directory_path() /
                         ("dfg_review_fixes_" + std::to_string(::getpid()))};
        fs::remove_all(tmp.path);
        fs::create_directories(tmp.path);

        test_metadata_lifecycle_and_abort_verification();
        test_file_verifier_replica_fallback(tmp.path / "verifier");
        test_chunk_store_edges_and_concurrent_remove(tmp.path / "store");
        test_codec_json_hasher_guards(tmp.path / "guards");
        test_splice_to_replicas_fanout();
        test_head_server_invalid_frame_closes_cleanly();

        std::cout << "PASS: review_fixes_test\n";
        return 0;
    } catch (const std::exception& e) {
        std::cerr << "FAIL: " << e.what() << "\n";
        return 1;
    }
}
