cmake_minimum_required(VERSION 3.20)
project(DFG_v2 LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)

# Build-time plane selection.
# Prefer separate executable targets gated by CMake options over runtime --type
# switching or #ifdef branches in a single main.cpp:
#   - Local dev builds everything by default (all ON).
#   - Docker/CI can build a single plane, e.g.:
#       cmake -S src -B build -DDFG_BUILD_HEAD_SERVER=ON -DDFG_BUILD_CHUNK_SERVER=OFF -DDFG_BUILD_CLIENT=OFF
#   - Link-time isolation keeps future deps separated (Redis only in dfg_metadata /
#     dfg-head-server; storage/compaction/io_uring only in dfg_storage / dfg-chunk-server).
option(DFG_BUILD_HEAD_SERVER "Build the control-plane dfg-head-server executable" ON)
option(DFG_BUILD_CHUNK_SERVER "Build the data-plane dfg-chunk-server executable" ON)
option(DFG_BUILD_CLIENT "Build the dfg-client executable" ON)
option(DFG_BUILD_TESTS "Build integration tests (requires head, chunk, and client)" ON)

find_package(OpenSSL REQUIRED)
find_package(Threads REQUIRED)

# Shared libraries (compiled once and reused by every plane and client).
add_library(dfg_config STATIC
    utils/config/json.cpp
    utils/config/config.cpp
)
target_include_directories(dfg_config PUBLIC ${CMAKE_CURRENT_SOURCE_DIR})
target_compile_options(dfg_config PRIVATE -Wall -Wextra)

add_library(dfg_argparse INTERFACE)
target_include_directories(dfg_argparse SYSTEM INTERFACE
    ${CMAKE_CURRENT_SOURCE_DIR}/third_party
)

add_library(dfg_crypto STATIC
    utils/crypto/sha256.cpp
)
target_include_directories(dfg_crypto PUBLIC ${CMAKE_CURRENT_SOURCE_DIR})
target_link_libraries(dfg_crypto PUBLIC OpenSSL::Crypto)
target_compile_options(dfg_crypto PRIVATE -Wall -Wextra)

add_library(dfg_net STATIC
    network/transport/socket.cpp
    network/transport/tcp_transport.cpp
    network/transport/tcp_endpoints.cpp
    network/transport/zero_copy.cpp
    network/rpc/rpc_codec.cpp
    network/rpc/rpc_codec_data.cpp
    network/rpc/rpc_frame.cpp
    network/heartbeat/heartbeat_client.cpp
)
target_include_directories(dfg_net PUBLIC ${CMAKE_CURRENT_SOURCE_DIR})
target_link_libraries(dfg_net PUBLIC dfg_crypto)
target_compile_options(dfg_net PRIVATE -Wall -Wextra)

# Control plane: head server (does NOT link dfg_storage or dfg_data_plane).
if(DFG_BUILD_HEAD_SERVER)
    # TODO(redis): Add Redis client dependency only to dfg_metadata once implemented.
    add_library(dfg_metadata STATIC
        server/head_server/metadata/in_memory_metadata_store.cpp
        server/head_server/metadata/in_memory_metadata_queries.cpp
    )
    target_include_directories(dfg_metadata PUBLIC ${CMAKE_CURRENT_SOURCE_DIR})
    target_link_libraries(dfg_metadata PUBLIC dfg_net dfg_crypto)
    target_compile_options(dfg_metadata PRIVATE -Wall -Wextra)

    add_library(dfg_control_plane STATIC
        server/head_server/handlers/control_rpc_handler.cpp
        server/head_server/workers/upload_forwarder.cpp
        server/head_server/workers/file_verifier.cpp
        server/head_server/head_server.cpp
    )
    target_include_directories(dfg_control_plane PUBLIC ${CMAKE_CURRENT_SOURCE_DIR})
    target_link_libraries(dfg_control_plane PUBLIC dfg_metadata dfg_net Threads::Threads)
    target_compile_options(dfg_control_plane PRIVATE -Wall -Wextra)

    add_executable(dfg-head-server
        server/head_server/head_config.cpp
        server/head_server/main.cpp
    )
    target_link_libraries(dfg-head-server PRIVATE dfg_control_plane dfg_config Threads::Threads)
    target_compile_options(dfg-head-server PRIVATE -Wall -Wextra)
endif()

# Data plane: chunk server (does NOT link dfg_metadata or dfg_control_plane).
if(DFG_BUILD_CHUNK_SERVER)
    add_library(dfg_storage STATIC
        server/chunk_server/storage/chunk_store_fs.cpp
        server/chunk_server/storage/chunk_store.cpp
    )
    target_include_directories(dfg_storage PUBLIC ${CMAKE_CURRENT_SOURCE_DIR})
    target_link_libraries(dfg_storage PUBLIC dfg_crypto)
    target_compile_options(dfg_storage PRIVATE -Wall -Wextra)

    add_library(dfg_data_plane STATIC
        server/chunk_server/handlers/chunk_rpc_handlers.cpp
        server/chunk_server/chunk_server.cpp
    )
    target_include_directories(dfg_data_plane PUBLIC ${CMAKE_CURRENT_SOURCE_DIR})
    target_link_libraries(dfg_data_plane PUBLIC dfg_storage dfg_net Threads::Threads)
    target_compile_options(dfg_data_plane PRIVATE -Wall -Wextra)

    add_executable(dfg-chunk-server
        server/chunk_server/chunk_config.cpp
        server/chunk_server/main.cpp
    )
    target_link_libraries(dfg-chunk-server PRIVATE dfg_data_plane dfg_config Threads::Threads)
    target_compile_options(dfg-chunk-server PRIVATE -Wall -Wextra)
endif()

# Client library and CLI.
if(DFG_BUILD_CLIENT)
    add_library(dfg_client_lib STATIC
        client/transfer/file_hasher.cpp
        client/transfer/chunk_transfer.cpp
        client/transfer/connection.cpp
    )
    target_include_directories(dfg_client_lib PUBLIC ${CMAKE_CURRENT_SOURCE_DIR})
    target_link_libraries(dfg_client_lib PUBLIC dfg_net dfg_crypto Threads::Threads)
    target_compile_options(dfg_client_lib PRIVATE -Wall -Wextra)

    add_executable(dfg-client
        client/cli/client_config.cpp
        client/cli/client_cli.cpp
        client/main.cpp
    )
    target_link_libraries(dfg-client PRIVATE dfg_client_lib dfg_config dfg_argparse)
    target_compile_options(dfg-client PRIVATE -Wall -Wextra)
endif()

# Tests (data-plane chunk repair test runs whenever chunk server is built).
if(DFG_BUILD_TESTS AND DFG_BUILD_CHUNK_SERVER)
    enable_testing()

    add_executable(chunk_repair_test
        tests/chunk_repair_test.cpp
    )
    target_link_libraries(chunk_repair_test PRIVATE dfg_data_plane dfg_storage dfg_net dfg_crypto Threads::Threads)
    target_compile_options(chunk_repair_test PRIVATE -Wall -Wextra)
    add_test(NAME chunk_repair_test COMMAND chunk_repair_test)

    add_executable(chunk_repair_edge_test
        tests/chunk_repair_edge_test.cpp
    )
    target_link_libraries(chunk_repair_edge_test PRIVATE dfg_data_plane dfg_storage dfg_net dfg_crypto Threads::Threads)
    target_compile_options(chunk_repair_edge_test PRIVATE -Wall -Wextra)
    add_test(NAME chunk_repair_edge_test COMMAND chunk_repair_edge_test)
endif()

# Integration tests (enabled when all plane binaries and client are built).
if(DFG_BUILD_TESTS AND DFG_BUILD_HEAD_SERVER AND DFG_BUILD_CHUNK_SERVER AND DFG_BUILD_CLIENT)
    enable_testing()

    add_executable(download_disconnect_test
        tests/download_disconnect_test.cpp
    )
    target_link_libraries(download_disconnect_test PRIVATE dfg_client_lib dfg_net dfg_crypto Threads::Threads)
    target_compile_definitions(download_disconnect_test PRIVATE
        DFG_HEAD_SERVER_BIN="$<TARGET_FILE:dfg-head-server>"
        DFG_CHUNK_SERVER_BIN="$<TARGET_FILE:dfg-chunk-server>"
    )
    target_compile_options(download_disconnect_test PRIVATE -Wall -Wextra)
    add_dependencies(download_disconnect_test dfg-head-server dfg-chunk-server)

    add_test(NAME download_disconnect_test COMMAND download_disconnect_test)

    add_executable(head_repair_e2e_test
        tests/head_repair_e2e_test.cpp
    )
    target_link_libraries(head_repair_e2e_test PRIVATE dfg_client_lib dfg_net dfg_crypto Threads::Threads)
    target_compile_definitions(head_repair_e2e_test PRIVATE
        DFG_HEAD_SERVER_BIN="$<TARGET_FILE:dfg-head-server>"
        DFG_CHUNK_SERVER_BIN="$<TARGET_FILE:dfg-chunk-server>"
    )
    target_compile_options(head_repair_e2e_test PRIVATE -Wall -Wextra)
    add_dependencies(head_repair_e2e_test dfg-head-server dfg-chunk-server)
    add_test(NAME head_repair_e2e_test COMMAND head_repair_e2e_test)

    add_executable(config_test
        tests/config_test.cpp
        server/head_server/head_config.cpp
        server/chunk_server/chunk_config.cpp
        client/cli/client_config.cpp
        client/cli/client_cli.cpp
    )
    target_link_libraries(config_test PRIVATE dfg_config dfg_argparse dfg_net dfg_crypto)
    target_compile_definitions(config_test PRIVATE
        DFG_CONFIG_DIR="${CMAKE_CURRENT_SOURCE_DIR}/../config"
    )
    target_compile_options(config_test PRIVATE -Wall -Wextra)
    add_test(NAME config_test COMMAND config_test)

    add_executable(review_fixes_test
        tests/review_fixes_test.cpp
    )
    target_link_libraries(review_fixes_test PRIVATE
        dfg_control_plane
        dfg_data_plane
        dfg_storage
        dfg_metadata
        dfg_client_lib
        dfg_config
        dfg_net
        dfg_crypto
        Threads::Threads
    )
    target_compile_options(review_fixes_test PRIVATE -Wall -Wextra)
    add_test(NAME review_fixes_test COMMAND review_fixes_test)

    add_executable(heartbeat_test
        tests/heartbeat_test.cpp
    )
    target_link_libraries(heartbeat_test PRIVATE
        dfg_control_plane
        dfg_data_plane
        dfg_storage
        dfg_metadata
        dfg_net
        dfg_crypto
        Threads::Threads
    )
    target_compile_options(heartbeat_test PRIVATE -Wall -Wextra)
    add_test(NAME heartbeat_test COMMAND heartbeat_test)
endif()
