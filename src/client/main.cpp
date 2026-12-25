#include "../utils/arg_parser.hpp"
#include "connection.hpp"

#include <cstdlib>
#include <filesystem>
#include <iostream>

int main(int argc, char** argv) {
    argparse::ArgumentParser program("dfg-client");

    program.add_argument("--action", "-a")
        .help("Action to perform: upload, download, ping, list, status, delete")
        .required()
        .choices("upload", "download", "ping", "list", "status", "delete");

    program.add_argument("--file", "-f")
        .help("Local file path (upload), remote filename (download/delete), or SHA-512 hex (status)");

    program.add_argument("--name", "-n")
        .help("Remote filename for upload (defaults to basename of --file)")
        .default_value(std::string(""));

    program.add_argument("--out", "-o")
        .help("Local output path for download (defaults to --file)")
        .default_value(std::string(""));

    program.add_argument("--host")
        .help("Head server host address")
        .required();

    program.add_argument("--port", "-p")
        .help("Head server port number")
        .required()
        .scan<'i', int>();

    program.add_argument("--chunk-size")
        .help("Fixed chunk size in bytes")
        .default_value(static_cast<uint64_t>(dfg::protocol::DEFAULT_CHUNK_SIZE))
        .scan<'u', uint64_t>();

    program.add_argument("--pool-size")
        .help("Parallel persistent TCP connections for chunk upload")
        .default_value(4)
        .scan<'i', int>();

    program.add_argument("--limit")
        .help("Page size for list action")
        .default_value(40)
        .scan<'i', int>();

    program.add_argument("--cursor")
        .help("Pagination cursor for list action")
        .default_value(std::string(""));

    try {
        program.parse_args(argc, argv);
    } catch (const std::exception& err) {
        std::cerr << err.what() << "\n" << program;
        return EXIT_FAILURE;
    }

    const auto action = program.get<std::string>("--action");
    const auto host = program.get<std::string>("--host");
    const int port_int = program.get<int>("--port");
    if (port_int <= 0 || port_int > 65535) {
        std::cerr << "Error: invalid port " << port_int << "\n";
        return EXIT_FAILURE;
    }

    dfg::client::DfgClient cli(host, static_cast<uint16_t>(port_int));

    if (action == "ping") {
        if (cli.ping()) {
            std::cout << "PONG from " << host << ":" << port_int << "\n";
            return EXIT_SUCCESS;
        }
        std::cerr << "PING failed\n";
        return EXIT_FAILURE;
    }

    if (action == "list") {
        const auto res = cli.list_files(static_cast<uint32_t>(program.get<int>("--limit")),
                                        program.get<std::string>("--cursor"));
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

    if (!program.present("--file")) {
        std::cerr << "Error: --file is required for action '" << action << "'\n";
        return EXIT_FAILURE;
    }
    const auto file = program.get<std::string>("--file");

    if (action == "upload") {
        auto remote = program.get<std::string>("--name");
        if (remote.empty()) {
            remote = std::filesystem::path(file).filename().string();
        }
        dfg::client::UploadOptions opts;
        opts.chunk_size_bytes = program.get<uint64_t>("--chunk-size");
        const int pool = program.get<int>("--pool-size");
        opts.pool_size = static_cast<std::size_t>(pool > 0 ? pool : 1);

        const auto res = cli.upload_file(file, remote, opts);
        if (!res.ok) {
            std::cerr << "Upload failed: " << res.error_message << "\n";
            return EXIT_FAILURE;
        }
        std::cout << "Upload OK name=" << remote
                  << " state=" << dfg::protocol::content_state_str(res.final_state)
                  << " size=" << res.file_size_bytes
                  << " sha512=" << dfg::crypto::digest_to_hex(res.file_hash) << "\n";
        return EXIT_SUCCESS;
    }

    if (action == "download") {
        auto out_path = program.get<std::string>("--out");
        if (out_path.empty()) {
            out_path = file;
        }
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
            std::cerr << "Error: --file must be a valid 128-char hex SHA-512 digest for status\n";
            return EXIT_FAILURE;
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

    return EXIT_FAILURE;
}
