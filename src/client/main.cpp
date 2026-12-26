#include "../utils/config.hpp"
#include "connection.hpp"

#include <cstdlib>
#include <filesystem>
#include <iostream>
#include <stdexcept>
#include <string>

// Client entrypoint (dfg-client).
// Reads settings from argv[1] or config/client.json.

namespace {

int run_action(const dfg::config::JsonValue& root) {
    const std::string host = dfg::config::cfg_required_string(root, "host");
    const int port_int = dfg::config::cfg_required_int(root, "port");
    if (port_int <= 0 || port_int > 65535) {
        throw std::invalid_argument("invalid port: " + std::to_string(port_int));
    }
    const std::string action = dfg::config::cfg_required_string(root, "action");
    const int io_timeout_ms = dfg::config::cfg_int(root, "io_timeout_ms", 30000);
    const int verify_timeout_ms = dfg::config::cfg_int(root, "verify_timeout_ms", 60000);

    dfg::client::DfgClient cli(host, static_cast<uint16_t>(port_int), io_timeout_ms);

    if (action == "ping") {
        if (cli.ping()) {
            std::cout << "PONG from " << host << ":" << port_int << "\n";
            return EXIT_SUCCESS;
        }
        std::cerr << "PING failed\n";
        return EXIT_FAILURE;
    }

    if (action == "list") {
        const auto limit = dfg::config::cfg_u32(root, "limit", 40);
        const auto cursor = dfg::config::cfg_string(root, "cursor", "");
        const auto res = cli.list_files(limit, cursor);
        if (!res.has_value()) {
            std::cerr << "LIST_FILES failed\n";
            return EXIT_FAILURE;
        }
        for (const auto& f : res->files) {
            std::cout << f.file_name << "\t" << f.file_size_bytes << "\t"
                      << dfg::crypto::digest_to_hex(f.file_hash) << "\n";
        }
        if (!res->next_cursor.empty()) {
            std::cout << "next_cursor=" << res->next_cursor << "\n";
        }
        return EXIT_SUCCESS;
    }

    const std::string file = dfg::config::cfg_required_string(root, "file");

    if (action == "upload") {
        std::string remote = dfg::config::cfg_string(root, "name", "");
        if (remote.empty()) remote = std::filesystem::path(file).filename().string();

        dfg::client::UploadOptions opts;
        const int pool = dfg::config::cfg_int(root, "pool_size", 0);
        opts.pool_size = static_cast<std::size_t>(pool > 0 ? pool : 0);
        opts.io_timeout_ms = io_timeout_ms;
        opts.verify_timeout_ms = verify_timeout_ms;

        const auto res = cli.upload_file(file, remote, opts);
        if (!res.ok) {
            std::cerr << "Upload failed: " << res.error_message << "\n";
            return EXIT_FAILURE;
        }
        std::cout << "Upload OK name=" << remote
                  << " state=" << dfg::protocol::content_state_str(res.final_state)
                  << " size=" << res.file_size_bytes
                  << " chunk_size=" << res.chunk_size_bytes
                  << " sha512=" << dfg::crypto::digest_to_hex(res.file_hash) << "\n";
        return EXIT_SUCCESS;
    }

    if (action == "download") {
        std::string out_path = dfg::config::cfg_string(root, "out", "");
        if (out_path.empty()) out_path = file;

        const auto res = cli.download_file(file, out_path);
        if (!res.ok) {
            std::cerr << "Download failed: " << res.error_message << "\n";
            return EXIT_FAILURE;
        }
        std::cout << "Download OK path=" << out_path
                  << " size=" << res.file_size_bytes
                  << " sha512=" << dfg::crypto::digest_to_hex(res.file_hash) << "\n";
        return EXIT_SUCCESS;
    }

    if (action == "status") {
        const auto hash = dfg::crypto::hex_to_sha512(file);
        if (!hash.has_value()) {
            throw std::invalid_argument("'file' must be a valid 128-char hex SHA-512 digest for status");
        }
        const auto st = cli.get_upload_status(*hash);
        if (!st.has_value()) {
            std::cerr << "Status not found\n";
            return EXIT_FAILURE;
        }
        std::cout << "state=" << dfg::protocol::content_state_str(st->state)
                  << " accepted=" << st->accepted_count << "/" << st->chunk_count << "\n";
        return EXIT_SUCCESS;
    }

    if (action == "delete") {
        const auto res = cli.delete_file(file);
        if (!res.has_value()) {
            std::cerr << "Delete failed\n";
            return EXIT_FAILURE;
        }
        std::cout << "Deleted " << res->file_name
                  << " gc_eligible=" << (res->gc_eligible ? "true" : "false") << "\n";
        return EXIT_SUCCESS;
    }

    throw std::invalid_argument("unknown action: " + action +
                                " (expected ping, upload, download, list, status, delete)");
}

} // namespace

int main(int argc, char** argv) {
    try {
        const std::string cfg_path = dfg::config::resolve_config_path(argc, argv, "config/client.json");
        const auto root = dfg::config::load_json_config(cfg_path);
        return run_action(root);
    } catch (const std::exception& e) {
        std::cerr << "[Client] error: " << e.what() << "\n";
        return EXIT_FAILURE;
    }
}
