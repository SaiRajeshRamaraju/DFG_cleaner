#include "utils/version.hpp"
#include "client/cli/client_cli.hpp"
#include "client/cli/client_config.hpp"
#include "client/transfer/connection.hpp"

#include <cstdlib>
#include <iostream>
#include <stdexcept>
#include <string>

// Client entrypoint (dfg-client).
// Takes action and per-operation arguments at runtime; reads optional defaults
// from config/client.json.

namespace {

// Dispatches the selected ClientAction via DfgClient and prints output.
// Returns EXIT_SUCCESS on success, or EXIT_FAILURE on RPC/action error.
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
        std::cout << "Upload OK name=" << cfg.remote_name << " state="
                  << dfg::protocol::content_state_str(res.final_state)
                  << " size=" << res.file_size_bytes
                  << " chunk_size=" << res.chunk_size_bytes
                  << " sha512=" << dfg::crypto::digest_to_hex(res.file_hash)
                  << "\n";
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
                  << " sha512=" << dfg::crypto::digest_to_hex(res.file_hash)
                  << "\n";
        return EXIT_SUCCESS;
    }
    case ClientAction::Status: {
        const auto st = cli.get_upload_status(cfg.status_hash);
        if (!st.has_value()) {
            std::cerr << "Status not found\n";
            return EXIT_FAILURE;
        }
        std::cout << "state=" << dfg::protocol::content_state_str(st->state)
                  << " accepted=" << st->accepted_count << "/"
                  << st->chunk_count << "\n";
        return EXIT_SUCCESS;
    }
    case ClientAction::Delete: {
        const auto res = cli.delete_file(cfg.file);
        if (!res.has_value()) {
            std::cerr << "Delete failed\n";
            return EXIT_FAILURE;
        }
        std::cout << "Deleted " << res->file_name
                  << " gc_eligible=" << (res->gc_eligible ? "true" : "false")
                  << "\n";
        return EXIT_SUCCESS;
    }
    }

    std::cerr << "[Client] error: unsupported action\n";
    return EXIT_FAILURE;
}

} // namespace

// Parses CLI args, handles --help/--version, and executes run_action().
// Prints usage on std::invalid_argument; returns EXIT_FAILURE on errors.
int main(int argc, char** argv) {
    try {
        const dfg::client::ClientCliResult parsed =
            dfg::client::parse_client_cli(argc, argv);
        if (parsed.show_help) {
            std::cout << dfg::client::client_usage();
            return EXIT_SUCCESS;
        }
        if (parsed.show_version) {
            std::cout << dfg::version::format_component_version(
                             "dfg-client", dfg::version::CLIENT_VERSION,
                             dfg::protocol::DFG_PROTOCOL_VERSION)
                      << "\n";
            return EXIT_SUCCESS;
        }
        return run_action(parsed.config);
    } catch (const std::invalid_argument& e) {
        std::cerr << "[Client] error: " << e.what() << "\n\n"
                  << dfg::client::client_usage();
        return EXIT_FAILURE;
    } catch (const std::exception& e) {
        std::cerr << "[Client] error: " << e.what() << "\n";
        return EXIT_FAILURE;
    }
}
