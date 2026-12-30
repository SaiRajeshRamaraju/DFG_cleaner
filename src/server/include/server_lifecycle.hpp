#pragma once

#include <chrono>
#include <csignal>
#include <cstdint>
#include <iostream>
#include <signal.h>
#include <stdexcept>
#include <string>
#include <string_view>
#include <thread>

namespace dfg::server_common {

// Shared startup, signal-handling, logging, and port-validation helpers used by
// every server executable (dfg-head-server, dfg-chunk-server, and future roles
// like a load balancer or GC worker).
//
// Why this header exists:
//   Each plane has its own executable target and small main.cpp (~50-80 lines)
//   rather than one binary switching on a runtime --type flag or #ifdef
//   branches. That keeps plane dependencies isolated at link time (e.g. Redis
//   stays in the control plane, disk storage deps stay in the data plane) while
//   avoiding duplicated boilerplate.
//
// Rule: DO NOT include plane-specific headers (metadata_types.hpp,
// in_memory_metadata_store.hpp, chunk_store.hpp, head_server.hpp,
// chunk_server.hpp) here, or both planes will lose link isolation.

inline volatile std::sig_atomic_t g_stop_requested = 0;

// Async-signal-safe handler that sets g_stop_requested to stop the server.
inline void handle_termination_signal(int) noexcept {
    g_stop_requested = 1;
}

// Resets g_stop_requested, ignores SIGPIPE so disconnects return EPIPE, and
// installs handle_termination_signal for SIGINT and SIGTERM.
inline void install_signal_handlers() noexcept {
    g_stop_requested = 0;

    // Ignore SIGPIPE so zero-copy sendfile() and splice() to disconnected peers
    // return EPIPE instead of killing the server process (exit 141).
    struct sigaction ignore_action{};
    ignore_action.sa_handler = SIG_IGN;
    sigemptyset(&ignore_action.sa_mask);
    ignore_action.sa_flags = 0;
    ::sigaction(SIGPIPE, &ignore_action, nullptr);

    struct sigaction term_action{};
    term_action.sa_handler = handle_termination_signal;
    sigemptyset(&term_action.sa_mask);
    term_action.sa_flags = 0;
    ::sigaction(SIGINT, &term_action, nullptr);
    ::sigaction(SIGTERM, &term_action, nullptr);
}

// Writes "[<component>] <message>\n" to stderr.
inline void log_info(std::string_view component, std::string_view message) {
    std::cerr << "[" << component << "] " << message << "\n";
}

// Writes "[<component>] error: <message>\n" to stderr.
inline void log_error(std::string_view component, std::string_view message) {
    std::cerr << "[" << component << "] error: " << message << "\n";
}

// Returns true if argv holds a single "--version" or "-v" flag.
inline bool is_version_flag(int argc, char* const* argv) noexcept {
    if (argc != 2 || !argv || !argv[1]) {
        return false;
    }
    const std::string_view arg(argv[1]);
    return arg == "--version" || arg == "-v";
}

// Validates port_int is in [0, 65535] and casts it to uint16_t.
// Throws std::invalid_argument if out of range.
inline uint16_t validate_port(int port_int) {
    if (port_int < 0 || port_int > 65535) {
        throw std::invalid_argument("invalid port: " +
                                    std::to_string(port_int));
    }
    return static_cast<uint16_t>(port_int);
}

// Sleeps until a termination signal or server exit, then stops and waits
// on the server.
template <typename ServerT> void wait_until_signal(ServerT& server) {
    while (!g_stop_requested && server.is_running()) {
        std::this_thread::sleep_for(std::chrono::milliseconds(100));
    }
    server.stop();
    server.wait();
}

} // namespace dfg::server_common
