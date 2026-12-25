cmake_minimum_required(VERSION 3.20)
project(DFG_v2 LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)

find_package(OpenSSL REQUIRED)
find_package(Threads REQUIRED)

# Reusable crypto/hashing library (SHA-256 & SHA-512)
add_library(dfg_crypto STATIC
    utils/sha256.cpp
)
target_include_directories(dfg_crypto PUBLIC ${CMAKE_CURRENT_SOURCE_DIR})
target_link_libraries(dfg_crypto PUBLIC OpenSSL::Crypto)
target_compile_options(dfg_crypto PRIVATE -Wall -Wextra)

# Reusable networking, zero-copy pipe/splice/tee, and RPC framing/codec library
add_library(dfg_net STATIC
    network/socket.cpp
    network/socket_io.cpp
    network/rpc.cpp
)
target_include_directories(dfg_net PUBLIC ${CMAKE_CURRENT_SOURCE_DIR})
target_link_libraries(dfg_net PUBLIC dfg_crypto)
target_compile_options(dfg_net PRIVATE -Wall -Wextra)

# Data-plane chunk storage library
add_library(dfg_storage STATIC
    server/chunk_server/chunk_store.cpp
)
target_include_directories(dfg_storage PUBLIC ${CMAKE_CURRENT_SOURCE_DIR})
target_link_libraries(dfg_storage PUBLIC dfg_crypto)
target_compile_options(dfg_storage PRIVATE -Wall -Wextra)

# Control-plane metadata store library (TODO: RedisMetadataStore + RedisClusterSync)
add_library(dfg_metadata STATIC
    server/head_server/metadata_store.cpp
)
target_include_directories(dfg_metadata PUBLIC ${CMAKE_CURRENT_SOURCE_DIR})
target_link_libraries(dfg_metadata PUBLIC dfg_net dfg_crypto)
target_compile_options(dfg_metadata PRIVATE -Wall -Wextra)

# Data-plane chunk server library
add_library(dfg_data_plane STATIC
    server/chunk_server/chunk_server.cpp
)
target_include_directories(dfg_data_plane PUBLIC ${CMAKE_CURRENT_SOURCE_DIR})
target_link_libraries(dfg_data_plane PUBLIC dfg_storage dfg_net Threads::Threads)
target_compile_options(dfg_data_plane PRIVATE -Wall -Wextra)

# Control-plane head server library
add_library(dfg_control_plane STATIC
    server/head_server/head_server.cpp
)
target_include_directories(dfg_control_plane PUBLIC ${CMAKE_CURRENT_SOURCE_DIR})
target_link_libraries(dfg_control_plane PUBLIC dfg_metadata dfg_net Threads::Threads)
target_compile_options(dfg_control_plane PRIVATE -Wall -Wextra)

# Reusable client library
add_library(dfg_client_lib STATIC
    client/connection.cpp
)
target_include_directories(dfg_client_lib PUBLIC ${CMAKE_CURRENT_SOURCE_DIR})
target_link_libraries(dfg_client_lib PUBLIC dfg_net dfg_crypto Threads::Threads)
target_compile_options(dfg_client_lib PRIVATE -Wall -Wextra)

# Executables
add_executable(dfg-server
    server/main.cpp
)
target_link_libraries(dfg-server PRIVATE
    dfg_control_plane
    dfg_data_plane
    dfg_metadata
    dfg_storage
    dfg_net
    Threads::Threads
)
target_compile_options(dfg-server PRIVATE -Wall -Wextra)

add_executable(dfg-client
    client/main.cpp
)
target_link_libraries(dfg-client PRIVATE dfg_client_lib)
target_compile_options(dfg-client PRIVATE -Wall -Wextra)
