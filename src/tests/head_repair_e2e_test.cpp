#include "client/transfer/connection.hpp"
#include "network/rpc/rpc_codec.hpp"
#include "network/rpc/rpc_frame.hpp"
#include "network/transport/tcp_transport.hpp"
#include "utils/crypto/sha256.hpp"

#include <chrono>
#include <csignal>
#include <cstdint>
#include <cstdio>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <regex>
#include <sstream>
#include <stdexcept>
#include <string>
#include <sys/wait.h>
#include <thread>
#include <unistd.h>
#include <vector>

namespace fs = std::filesystem;
using namespace dfg::protocol;

namespace {

struct ChildGuard {
    pid_t pid = -1;

    ~ChildGuard() { stop(); }

    void stop() noexcept {
        if (pid <= 0)
            return;
        ::kill(pid, SIGTERM);
        int status = 0;
        ::waitpid(pid, &status, 0);
        pid = -1;
    }

    [[nodiscard]] bool is_alive() const noexcept {
        if (pid <= 0)
            return false;
        int status = 0;
        return ::waitpid(pid, &status, WNOHANG) == 0;
    }
};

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

void write_text(const fs::path& p, const std::string& text) {
    fs::create_directories(p.parent_path());
    std::ofstream ofs(p, std::ios::trunc);
    assert_true(ofs.is_open(), "failed to write " + p.string());
    ofs << text;
}

void write_bytes(const fs::path& p, const std::vector<uint8_t>& data) {
    fs::create_directories(p.parent_path());
    std::ofstream ofs(p, std::ios::binary | std::ios::trunc);
    assert_true(ofs.is_open(), "failed to write " + p.string());
    ofs.write(reinterpret_cast<const char*>(data.data()),
              static_cast<std::streamsize>(data.size()));
}

std::vector<uint8_t> read_bytes(const fs::path& p) {
    std::ifstream ifs(p, std::ios::binary | std::ios::ate);
    assert_true(ifs.is_open(), "failed to open " + p.string());
    const auto sz = ifs.tellg();
    ifs.seekg(0, std::ios::beg);
    std::vector<uint8_t> buf(static_cast<std::size_t>(sz));
    if (sz > 0)
        ifs.read(reinterpret_cast<char*>(buf.data()), sz);
    return buf;
}

std::vector<fs::path> list_quarantined(const fs::path& storage_dir) {
    std::vector<fs::path> files;
    const fs::path qdir = storage_dir / ".quarantine";
    std::error_code ec;
    if (!fs::exists(qdir, ec))
        return files;
    for (const auto& entry : fs::directory_iterator(qdir, ec)) {
        if (entry.is_regular_file())
            files.push_back(entry.path());
    }
    return files;
}

pid_t spawn_with_log(const std::string& bin, const fs::path& cfg_path,
                     const fs::path& log_path) {
    const pid_t pid = ::fork();
    if (pid < 0)
        throw std::runtime_error("fork failed");
    if (pid == 0) {
        FILE* f = std::fopen(log_path.c_str(), "w");
        if (f) {
            ::dup2(::fileno(f), STDOUT_FILENO);
            ::dup2(::fileno(f), STDERR_FILENO);
            std::fclose(f);
        }
        const std::string cfg_str = cfg_path.string();
        ::execl(bin.c_str(), bin.c_str(), cfg_str.c_str(), nullptr);
        ::_exit(127);
    }
    return pid;
}

uint16_t wait_for_bound_port(const ChildGuard& child, const fs::path& log_path,
                             int timeout_ms = 5000) {
    static const std::regex kPortRe(R"(listening on [^:\s]+:(\d+))");
    const auto deadline = std::chrono::steady_clock::now() +
                          std::chrono::milliseconds(timeout_ms);
    while (std::chrono::steady_clock::now() < deadline) {
        assert_true(child.is_alive(),
                    "server exited before listening; log=" + log_path.string());
        std::ifstream ifs(log_path);
        if (ifs.is_open()) {
            std::ostringstream ss;
            ss << ifs.rdbuf();
            std::smatch m;
            const std::string content = ss.str();
            if (std::regex_search(content, m, kPortRe)) {
                return static_cast<uint16_t>(std::stoi(m[1].str()));
            }
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }
    throw std::runtime_error("timed out waiting for bound port in " +
                             log_path.string());
}

std::vector<uint8_t>
download_chunk_direct(uint16_t port, const dfg::crypto::Sha512Digest& file_hash,
                      uint64_t chunk_index) {
    auto conn = dfg::net::TcpConnector::connect("127.0.0.1", port, 2000);
    assert_true(send_frame(conn, MsgType::DOWNLOAD_CHUNK,
                           encode(DownloadChunkRequest{file_hash, chunk_index}),
                           2000),
                "send DOWNLOAD_CHUNK failed");
    MessageHeader hdr{};
    std::vector<uint8_t> payload;
    assert_true(recv_frame(conn, hdr, payload, 1024 * 1024, 2000) &&
                    static_cast<MsgType>(hdr.msg_type) ==
                        MsgType::DOWNLOAD_RESP,
                "expected DOWNLOAD_RESP from chunk server");
    ByteReader r(payload.data(), payload.size());
    uint64_t chunk_len = 0;
    assert_true(r.read_u64(chunk_len) &&
                    chunk_len == payload.size() - DOWNLOAD_RESP_PREFIX_SIZE,
                "invalid DOWNLOAD_RESP length");
    return std::vector<uint8_t>(payload.begin() + DOWNLOAD_RESP_PREFIX_SIZE,
                                payload.end());
}

} // namespace

int main() {
    try {
        TempDirGuard tmp{fs::temp_directory_path() /
                         ("dfg_head_repair_" + std::to_string(::getpid()))};
        fs::remove_all(tmp.path);
        fs::create_directories(tmp.path);

        const fs::path head_cfg = tmp.path / "head.json";
        const fs::path head_log = tmp.path / "head.log";
        write_text(head_cfg, R"({
            "host": "127.0.0.1",
            "port": 0,
            "node_id": "head-test",
            "replication_factor": 2,
            "chunk_size_override": 0
        })");
        ChildGuard head{
            spawn_with_log(DFG_HEAD_SERVER_BIN, head_cfg, head_log)};
        const uint16_t head_port = wait_for_bound_port(head, head_log);

        const fs::path c1_dir = tmp.path / "chunks1";
        const fs::path c2_dir = tmp.path / "chunks2";
        const fs::path c1_cfg = tmp.path / "chunk1.json";
        const fs::path c2_cfg = tmp.path / "chunk2.json";
        const fs::path c1_log = tmp.path / "chunk1.log";
        const fs::path c2_log = tmp.path / "chunk2.log";

        auto make_chunk_cfg = [&](const std::string& id, const fs::path& dir) {
            return std::string(R"({"host":"127.0.0.1","port":0,"node_id":")") +
                   id + R"(","advertise_host":"127.0.0.1","storage_dir":")" +
                   dir.string() + R"(","head_endpoint":"127.0.0.1:)" +
                   std::to_string(head_port) + R"("})";
        };
        write_text(c1_cfg, make_chunk_cfg("chunk-1", c1_dir));
        write_text(c2_cfg, make_chunk_cfg("chunk-2", c2_dir));

        ChildGuard c1{spawn_with_log(DFG_CHUNK_SERVER_BIN, c1_cfg, c1_log)};
        ChildGuard c2{spawn_with_log(DFG_CHUNK_SERVER_BIN, c2_cfg, c2_log)};
        const uint16_t c1_port = wait_for_bound_port(c1, c1_log);
        const uint16_t c2_port = wait_for_bound_port(c2, c2_log);

        // Prepare payload and pre-seed a corrupted copy of chunk 0 on chunk-2
        // so CHUNK_REPLICATION hits Conflict and head triggers REPAIR_CHUNK
        // from chunk-1.
        std::vector<uint8_t> payload(65536);
        for (std::size_t i = 0; i < payload.size(); ++i) {
            payload[i] = static_cast<uint8_t>((i * 47 + 9) & 0xFF);
        }
        const auto file_hash = dfg::crypto::sha512(payload);
        const std::string hex = dfg::crypto::digest_to_hex(file_hash);

        auto garbage = payload;
        garbage[0] ^= 0xFF;
        garbage[512] ^= 0x55;
        write_bytes(c2_dir / hex.substr(0, 2) / hex / "0.chunk", garbage);

        const fs::path in_path = tmp.path / "payload.bin";
        write_bytes(in_path, payload);

        // Wait briefly for both chunk servers to finish startup REGISTER_NODE.
        dfg::client::DfgClient head_cli("127.0.0.1", head_port, 15000);
        dfg::client::UploadSummary up;
        const auto deadline =
            std::chrono::steady_clock::now() + std::chrono::seconds(3);
        while (true) {
            up = head_cli.upload_file(in_path.string(), "repaired.bin");
            if (up.ok || std::chrono::steady_clock::now() >= deadline ||
                up.error_message.find("insufficient healthy chunk servers") ==
                    std::string::npos) {
                break;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(50));
        }
        assert_true(up.ok && up.final_state == ContentState::Committed,
                    "upload with one corrupted replica failed: " +
                        up.error_message);

        assert_true(list_quarantined(c1_dir).empty(),
                    "healthy replica chunk-1 must not quarantine");
        const auto q2 = list_quarantined(c2_dir);
        assert_true(
            q2.size() == 1,
            "corrupted replica chunk-2 must quarantine its bad copy once");
        assert_true(
            read_bytes(q2[0]) == garbage,
            "quarantined file on chunk-2 does not match seeded garbage");

        assert_true(download_chunk_direct(c1_port, file_hash, 0) == payload,
                    "chunk-1 served mismatched bytes");
        assert_true(download_chunk_direct(c2_port, file_hash, 0) == payload,
                    "chunk-2 served mismatched bytes after auto-repair");
        assert_true(head.is_alive() && c1.is_alive() && c2.is_alive(),
                    "server exited unexpectedly");

        std::cout << "PASS: head server auto-repaired corrupted replica via "
                     "REPAIR_CHUNK during upload\n";
        return 0;
    } catch (const std::exception& e) {
        std::cerr << "FAIL: " << e.what() << "\n";
        return 1;
    }
}
