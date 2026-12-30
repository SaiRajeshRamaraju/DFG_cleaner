#include "client/transfer/connection.hpp"
#include "network/rpc/rpc_codec.hpp"
#include "network/rpc/rpc_frame.hpp"
#include "network/transport/tcp_transport.hpp"

#include <cassert>
#include <chrono>
#include <csignal>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <regex>
#include <sstream>
#include <string>
#include <sys/socket.h>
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
        const pid_t r = ::waitpid(pid, &status, WNOHANG);
        return r == 0;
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

void write_text(const fs::path& p, const std::string& text) {
    std::ofstream ofs(p, std::ios::trunc);
    if (!ofs.is_open())
        throw std::runtime_error("failed to write " + p.string());
    ofs << text;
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
        if (!child.is_alive()) {
            throw std::runtime_error("server exited before listening; log=" +
                                     log_path.string());
        }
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
    throw std::runtime_error("timed out waiting for server port in " +
                             log_path.string());
}

void assert_true(bool cond, const std::string& msg) {
    if (!cond)
        throw std::runtime_error("ASSERTION FAILED: " + msg);
}

std::vector<uint8_t> read_file(const fs::path& p) {
    std::ifstream ifs(p, std::ios::binary | std::ios::ate);
    assert_true(ifs.is_open(), "failed to open " + p.string());
    const auto sz = ifs.tellg();
    ifs.seekg(0, std::ios::beg);
    std::vector<uint8_t> buf(static_cast<std::size_t>(sz));
    if (sz > 0)
        ifs.read(reinterpret_cast<char*>(buf.data()), sz);
    return buf;
}

} // namespace

int main() {
    try {
        TempDirGuard tmp{fs::temp_directory_path() /
                         ("dfg_dl_disc_" + std::to_string(::getpid()))};
        fs::remove_all(tmp.path);
        fs::create_directories(tmp.path);

        const fs::path head_cfg = tmp.path / "head.json";
        const fs::path head_log = tmp.path / "head.log";
        write_text(head_cfg, R"({
            "host": "127.0.0.1",
            "port": 0,
            "node_id": "head-test",
            "replication_factor": 1,
            "chunk_size_override": 0
        })");

        ChildGuard head{
            spawn_with_log(DFG_HEAD_SERVER_BIN, head_cfg, head_log)};
        const uint16_t head_port = wait_for_bound_port(head, head_log);

        const fs::path chunk_cfg = tmp.path / "chunk.json";
        const fs::path chunk_log = tmp.path / "chunk.log";
        write_text(chunk_cfg, std::string(R"({"host":"127.0.0.1","port":0,)") +
                                  R"("node_id":"chunk-test",)" +
                                  R"("advertise_host":"127.0.0.1",)" +
                                  R"("storage_dir":")" +
                                  (tmp.path / "chunks").string() +
                                  R"(","head_endpoint":"127.0.0.1:)" +
                                  std::to_string(head_port) + R"("})");

        ChildGuard chunk{
            spawn_with_log(DFG_CHUNK_SERVER_BIN, chunk_cfg, chunk_log)};
        const uint16_t chunk_port = wait_for_bound_port(chunk, chunk_log);

        // Wait briefly for chunk server startup REGISTER_NODE to reach head
        // server.
        std::this_thread::sleep_for(std::chrono::milliseconds(100));

        // Upload a 16 MiB file so sendfile() spans multiple kernel writes.
        constexpr std::size_t kFileSize = 16ULL * 1024 * 1024;
        std::vector<uint8_t> payload(kFileSize);
        for (std::size_t i = 0; i < kFileSize; ++i) {
            payload[i] = static_cast<uint8_t>((i * 37 + 13) & 0xFF);
        }
        const fs::path in_path = tmp.path / "payload.bin";
        {
            std::ofstream ofs(in_path, std::ios::binary | std::ios::trunc);
            ofs.write(reinterpret_cast<const char*>(payload.data()),
                      static_cast<std::streamsize>(payload.size()));
        }

        dfg::client::DfgClient head_cli("127.0.0.1", head_port, 30000);
        const auto up = head_cli.upload_file(in_path.string(), "payload.bin");
        assert_true(up.ok && up.final_state == ContentState::Committed,
                    "initial 16 MiB upload failed: " + up.error_message);

        // Open downloads directly against dfg-chunk-server, read only a tiny
        // prefix, and close mid-stream (alternating graceful FIN close and
        // SO_LINGER RST).
        constexpr int kDisconnectRounds = 25;
        for (int i = 0; i < kDisconnectRounds; ++i) {
            auto conn =
                dfg::net::TcpConnector::connect("127.0.0.1", chunk_port, 2000);
            const int rcvbuf = 4096;
            ::setsockopt(conn.fd(), SOL_SOCKET, SO_RCVBUF, &rcvbuf,
                         sizeof(rcvbuf));

            assert_true(
                send_frame(conn, MsgType::DOWNLOAD_CHUNK,
                           encode(DownloadChunkRequest{up.file_hash, 0}), 2000),
                "failed to send DOWNLOAD_CHUNK");

            uint8_t prefix[64]{};
            (void)conn.recv(prefix, sizeof(prefix));

            if (i % 2 == 0) {
                const struct linger lg{1, 0};
                ::setsockopt(conn.fd(), SOL_SOCKET, SO_LINGER, &lg, sizeof(lg));
            }
            conn.close();
            std::this_thread::sleep_for(std::chrono::milliseconds(2));

            assert_true(chunk.is_alive(),
                        "dfg-chunk-server died on disconnect round " +
                            std::to_string(i));
        }

        // Verify chunk server still responds to PING and serves a full intact
        // download.
        dfg::client::DfgClient chunk_cli("127.0.0.1", chunk_port, 2000);
        assert_true(
            chunk_cli.ping(),
            "dfg-chunk-server failed PING after mid-stream disconnects");
        assert_true(head_cli.ping(),
                    "dfg-head-server failed PING after mid-stream disconnects");

        const fs::path out_path = tmp.path / "payload_out.bin";
        const auto dl =
            head_cli.download_file("payload.bin", out_path.string());
        assert_true(dl.ok, "follow-up download failed: " + dl.error_message);
        assert_true(read_file(out_path) == payload,
                    "downloaded bytes mismatch original payload");
        assert_true(chunk.is_alive() && head.is_alive(),
                    "server exited unexpectedly");

        std::cout << "PASS: dfg-chunk-server survived " << kDisconnectRounds
                  << " mid-stream download disconnects and served intact 16 "
                     "MiB download\n";
        return 0;
    } catch (const std::exception& e) {
        std::cerr << "FAIL: " << e.what() << "\n";
        return 1;
    }
}
