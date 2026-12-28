#include "../utils/config.hpp"
#include "client_config.hpp"
#include "connection.hpp"

#include <cstdlib>
#include <iostream>
#include <string>

// Client entrypoint (dfg-client).
// Reads settings from argv[1] or config/client.json via client_config.hpp.

namespace {

int run_action(const dfg::client::ClientConfig& cfg) {
    using dfg::client::ClientAction;

    dfg::client::DfgClient cli(cfg.host, cfg.port, cfg.io_timeout_ms);

    switch (cfg.action) {
        case ClientAction::Ping: {
            if (cli.ping()) {
                std::cout << "PONG from " << cfg.host << ":" << cfg.port << "\n";
                return EXIT_SUCCESS;
            }
            std::cerr << "PING failed\n";
            return EXIT_FAILURE;
        }
        case ClientAction::List: {
            const auto res = cli.list_files(cfg.limit, cfg.cursor);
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
        case ClientAction::Upload: {
            dfg::client::UploadOptions opts;
            opts.pool_size = cfg.pool_size;
            opts.io_timeout_ms = cfg.io_timeout_ms;
            opts.verify_timeout_ms = cfg.verify_timeout_ms;

            const auto res = cli.upload_file(cfg.file, cfg.remote_name, opts);
            if (!res.ok) {
                std::cerr << "Upload failed: " << res.error_message << "\n";
                return EXIT_FAILURE;
            }
            std::cout << "Upload OK name=" << cfg.remote_name
                      << " state=" << dfg::protocol::content_state_str(res.final_state)
                      << " size=" << res.file_size_bytes
                      << " chunk_size=" << res.chunk_size_bytes
                      << " sha512=" << dfg::crypto::digest_to_hex(res.file_hash) << "\n";
            return EXIT_SUCCESS;
        }
        case ClientAction::Download: {
            const auto res = cli.download_file(cfg.file, cfg.out_path);
            if (!res.ok) {
                std::cerr << "Download failed: " << res.error_message << "\n";
                return EXIT_FAILURE;
            }
            std::cout << "Download OK path=" << cfg.out_path
                      << " size=" << res.file_size_bytes
                      << " sha512=" << dfg::crypto::digest_to_hex(res.file_hash) << "\n";
            return EXIT_SUCCESS;
        }
        case ClientAction::Status: {
            const auto st = cli.get_upload_status(cfg.status_hash);
            if (!st.has_value()) {
                std::cerr << "Status not found\n";
                return EXIT_FAILURE;
            }
            std::cout << "state=" << dfg::protocol::content_state_str(st->state)
                      << " accepted=" << st->accepted_count << "/" << st->chunk_count << "\n";
            return EXIT_SUCCESS;
        }
        case ClientAction::Delete: {
            const auto res = cli.delete_file(cfg.file);
            if (!res.has_value()) {
                std::cerr << "Delete failed\n";
                return EXIT_FAILURE;
            }
            std::cout << "Deleted " << res->file_name
                      << " gc_eligible=" << (res->gc_eligible ? "true" : "false") << "\n";
            return EXIT_SUCCESS;
        }
    }

    std::cerr << "[Client] error: unsupported action\n";
    return EXIT_FAILURE;
}

} // namespace

int main(int argc, char** argv) {
    try {
        const std::string cfg_path = dfg::config::resolve_config_path(argc, argv, "config/client.json");
        const dfg::client::ClientConfig cfg = dfg::client::load_client_config(cfg_path);
        return run_action(cfg);
    } catch (const std::exception& e) {
        std::cerr << "[Client] error: " << e.what() << "\n";
        return EXIT_FAILURE;
    }
}
