#include "../network/socket.hpp"
#include "../utils/arg_parser.hpp"
#include "chunk_server/chunk_server.hpp"
#include "head_server/head_server.hpp"

#include <chrono>
#include <csignal>
#include <cstdlib>
#include <iostream>
#include <string>
#include <thread>
#include <vector>

namespace {

volatile std::sig_atomic_t g_stop_requested = 0;

void handle_signal(int) noexcept {
    g_stop_requested = 1;
}

std::vector<std::string> split_csv(const std::string& input) {
    std::vector<std::string> tokens;
    std::size_t start = 0;
    while (start < input.size()) {
        const std::size_t comma = input.find(',', start);
        const std::size_t end = (comma == std::string::npos) ? input.size() : comma;
        if (end > start) {
            tokens.push_back(input.substr(start, end - start));
        }
        if (comma == std::string::npos) {
            break;
        }
        start = comma + 1;
    }
    return tokens;
}

void register_initial_chunk_servers(dfg::metadata::IMetadataStore& store,
                                    const std::string& spec) {
    for (const auto& entry : split_csv(spec)) {
        std::string node_id;
        std::string endpoint = entry;
        if (const auto eq = entry.find('='); eq != std::string::npos) {
            node_id = entry.substr(0, eq);
            endpoint = entry.substr(eq + 1);
        }
        const auto parsed = dfg::net::parse_host_port(endpoint);
        if (!parsed.has_value()) {
            throw std::invalid_argument("Invalid chunk server endpoint: " + entry);
        }
        if (node_id.empty()) {
            node_id = parsed->first + ":" + std::to_string(parsed->second);
        }
        store.register_chunk_server(
            dfg::protocol::NodeEndpoint{node_id, parsed->first, parsed->second});
        std::cerr << "[HeadServer] registered chunk server " << node_id
                  << " (" << parsed->first << ":" << parsed->second << ")\n";
    }
}

template <typename ServerT>
void wait_until_signal(ServerT& server) {
    while (!g_stop_requested && server.is_running()) {
        std::this_thread::sleep_for(std::chrono::milliseconds(100));
    }
    server.stop();
    server.wait();
}

} // namespace

int main(int argc, char** argv) {
    std::signal(SIGINT, handle_signal);
    std::signal(SIGTERM, handle_signal);

    argparse::ArgumentParser program("dfg-server");
    program.add_argument("--type", "-t")
        .help("Server plane to run: head (control plane) or chunk (data plane)")
        .choices("head", "chunk")
        .required();

    program.add_argument("--host")
        .help("Bind host address")
        .default_value(std::string("0.0.0.0"));

    program.add_argument("--port", "-p")
        .help("TCP port to listen on")
        .required()
        .scan<'i', int>();

    program.add_argument("--storage", "-s")
        .help("Directory for on-disk chunk storage")
        .default_value(std::string("/var/dfg/chunks"));

    program.add_argument("--node-id")
        .help("Stable node identifier")
        .default_value(std::string(""));

    program.add_argument("--advertise-host")
        .help("Reachable host advertised by chunk server")
        .default_value(std::string("127.0.0.1"));

    program.add_argument("--head")
        .help("Head server host:port for chunk server startup registration")
        .default_value(std::string(""));

    program.add_argument("--chunk-servers")
        .help("Comma-separated [id=]host:port list pre-registered on head server")
        .default_value(std::string(""));

    program.add_argument("--replication-factor", "-r")
        .help("Required durable replica count per chunk")
        .default_value(1)
        .scan<'i', int>();

    program.add_argument("--chunk-size")
        .help("Fixed chunk size in bytes")
        .default_value(static_cast<uint64_t>(dfg::protocol::DEFAULT_CHUNK_SIZE))
        .scan<'u', uint64_t>();

    try {
        program.parse_args(argc, argv);
    } catch (const std::exception& e) {
        std::cerr << e.what() << "\n" << program;
        return EXIT_FAILURE;
    }

    const auto server_type = program.get<std::string>("--type");
    const auto host = program.get<std::string>("--host");
    const auto port_int = program.get<int>("--port");
    if (port_int < 0 || port_int > 65535) {
        std::cerr << "Error: invalid port " << port_int << "\n";
        return EXIT_FAILURE;
    }
    const auto port = static_cast<uint16_t>(port_int);

    try {
        if (server_type == "head") {
            // TODO(redis): Replace InMemoryMetadataStore with RedisMetadataStore once Redis
            // persistence and cross-head synchronization are implemented.
            dfg::metadata::InMemoryMetadataStore metadata;
            const auto initial_nodes = program.get<std::string>("--chunk-servers");
            if (!initial_nodes.empty()) {
                register_initial_chunk_servers(metadata, initial_nodes);
            }

            dfg::head_server::HeadServerConfig cfg;
            cfg.bind_host = host;
            cfg.port = port;
            const auto node_id = program.get<std::string>("--node-id");
            cfg.head_id = node_id.empty() ? ("head-" + std::to_string(port)) : node_id;
            const int rf = program.get<int>("--replication-factor");
            if (rf <= 0) {
                throw std::invalid_argument("--replication-factor must be positive");
            }
            cfg.replication_factor = static_cast<std::size_t>(rf);
            cfg.chunk_size_bytes = program.get<uint64_t>("--chunk-size");

            dfg::head_server::HeadServer server(std::move(cfg), metadata);
            server.start();
            std::cerr << "[HeadServer] control plane listening on " << host << ":"
                      << server.port() << " (id=" << node_id << ", rf=" << rf << ")\n";
            wait_until_signal(server);
        } else {
            dfg::storage::FileChunkStore store(program.get<std::string>("--storage"));
            dfg::cluster_server::ChunkServerConfig cfg;
            cfg.bind_host = host;
            cfg.port = port;
            cfg.node_id = program.get<std::string>("--node-id");
            cfg.advertise_host = program.get<std::string>("--advertise-host");
            cfg.head_endpoint = program.get<std::string>("--head");

            dfg::cluster_server::ChunkServer server(std::move(cfg), store);
            server.start();
            std::cerr << "[ChunkServer] data plane listening on " << host << ":"
                      << server.port() << " storage=" << program.get<std::string>("--storage") << "\n";
            wait_until_signal(server);
        }
    } catch (const std::exception& e) {
        std::cerr << "Fatal server error: " << e.what() << "\n";
        return EXIT_FAILURE;
    }

    return EXIT_SUCCESS;
}
