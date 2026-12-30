# Server Directory Structure

`src/server/` contains the two server planes, each built as its own executable over shared static libraries (`dfg_crypto`, `dfg_net`) with link-time isolation:

```text
src/server/
├── include/          # Plane-agnostic server helpers
├── head_server/      # Control plane (dfg-head-server)
│   ├── metadata/     # dfg_metadata
│   ├── handlers/     # Control-plane RPC dispatch
│   └── workers/      # Upload forwarding and SHA-512 verification
└── chunk_server/     # Data plane    (dfg-chunk-server)
    ├── storage/      # dfg_storage
    └── handlers/     # Data-plane RPC handlers
```

Dependency direction (no cross-plane includes allowed):

```text
dfg_crypto ──┐
             ├──> dfg_net ──┬──> dfg_metadata ──> dfg_control_plane ──> dfg-head-server
             │              ├──> dfg_data_plane ──────────────────────> dfg-chunk-server
             └──────────────┴──> dfg_storage ───┘
```

---

## `include/` (Shared Server Helpers)

| File | Role |
| --- | --- |
| `server_lifecycle.hpp` | Header-only helpers shared by all server entrypoints: `install_signal_handlers()` (`SIGINT`/`SIGTERM`), `wait_until_signal()`, `log_info()`, `log_error()`, and `validate_port()`. Must **never** include plane-specific headers. |

---

## `head_server/` (Control Plane - `dfg-head-server`)

CMake targets: `dfg_metadata`, `dfg_control_plane`, `dfg-head-server` (gated by `DFG_BUILD_HEAD_SERVER`).
Does **not** link `dfg_storage` or `dfg_data_plane`.

| File | Role |
| --- | --- |
| `main.cpp` | Thin CLI entrypoint (~50 lines): loads `argv[1]` or `config/head_server.json` via `head_config.hpp`, registers initial chunk servers, wires `InMemoryMetadataStore` and `HeadServer`, and waits on signals via `server_lifecycle.hpp`. |
| `head_config.{hpp,cpp}` | Parses and validates `head_server.json` into `HeadAppConfig` (`HeadServerConfig` and initial `NodeEndpoint` entries) via `dfg_config`. |
| `head_server.{hpp,cpp}` | Orchestrator owning the non-blocking Linux `epoll` loop, bounded per-session framing (leaves `UPLOAD_CHUNK` bytes in kernel buffers), `eventfd` wakeup, and bounded upload/verification worker pools. |
| `handlers/control_rpc_handler.{hpp,cpp}` | Pure control-plane RPC dispatcher (`PING`, `GET_SERVER_CONFIG`, `REGISTER_NODE`, `REGISTER_UPLOAD`, `REGISTER_MANIFEST_PART`, `FINALIZE_MANIFEST`, `GET_UPLOAD_STATUS`, `COMPLETE_UPLOAD`, `GET_METADATA`, `LIST_FILES`, `DELETE_FILE`) and server-owned chunk-size policy (`16 MiB` for files `<= 1 GiB`, `64 MiB` for files `> 1 GiB`, or fixed override). |
| `workers/upload_forwarder.{hpp,cpp}` | Executes `UPLOAD_CHUNK` forwarding tasks: zero-copy `pipe2()`/`splice()`/`tee()` fan-out to chunk servers, replica ACK validation, peer-to-peer `REPAIR_CHUNK`, and authoritative metadata commit before sending `UPLOAD_ACK`. |
| `workers/file_verifier.{hpp,cpp}` | Ordered async whole-file SHA-512 verification outside metadata locks, with alternate-replica retry before committing (`COMMITTED`) or marking `VERIFICATION_FAILED`. |
| `metadata/metadata_types.hpp` | `IMetadataStore`, `IMetadataSync`, `NoopMetadataSync`, plan/result structs, and `normalize_filename()`. |
| `metadata/in_memory_metadata_store.{hpp,cpp}` | Single-node `InMemoryMetadataStore` write transitions (filename uniqueness, whole-file dedup/waiting aliases, atomic manifest batches, sealing, replica/chunk acceptance, verification leases, alias-safe delete). |
| `metadata/in_memory_metadata_queries.cpp` | Read and planning queries on `InMemoryMetadataStore` (`list_chunk_servers`, `get_chunk_transfer_plan`, `get_upload_status`, `get_verification_plan`, `get_file_metadata`, `list_committed_files`). |

> **Redis TODO:** Future Redis persistence (`RedisMetadataStore`) and cross-head synchronization (`RedisClusterSync`) plug in behind `IMetadataStore` and `IMetadataSync` inside `dfg_metadata` without touching `HeadServer` or `ChunkServer`.

---

## `chunk_server/` (Data Plane - `dfg-chunk-server`)

CMake targets: `dfg_storage`, `dfg_data_plane`, `dfg-chunk-server` (gated by `DFG_BUILD_CHUNK_SERVER`).
Does **not** link `dfg_metadata` or `dfg_control_plane`.

| File | Role |
| --- | --- |
| `main.cpp` | Thin CLI entrypoint (~35 lines): loads `argv[1]` or `config/chunk_server.json` via `chunk_config.hpp`, wires `FileChunkStore` and `ChunkServer`, and waits on signals via `server_lifecycle.hpp`. |
| `chunk_config.{hpp,cpp}` | Parses and validates `chunk_server.json` into `ChunkAppConfig` (`storage_dir` and `ChunkServerConfig`) via `dfg_config`. |
| `chunk_server.{hpp,cpp}` | Owns the listener `poll()` accept loop, `eventfd` wakeup, bounded worker pool, optional startup `REGISTER_NODE` with the head server, and per-connection RPC framing loop. |
| `handlers/chunk_rpc_handlers.{hpp,cpp}` | Data-plane RPC handlers over `IChunkStore`: `CHUNK_REPLICATION` (bounded streaming write), `DOWNLOAD_CHUNK` (zero-copy `sendfile()`), `REPAIR_CHUNK` (peer-to-peer pull + SHA-256 verification), and `DELETE_CHUNK` (idempotent removal). |
| `storage/chunk_store.{hpp,cpp}` | `IChunkStore`, `IChunkWriteSession`, RAII `ChunkReadHandle`, and `FileChunkStore` (Option A layout: `<base_dir>/<sha512[0..1]>/<sha512>/<chunk_index>.chunk`). Streams into `<base_dir>/.tmp/`, verifies size + SHA-256, calls `fdatasync()`, publishes with `renameat2(..., RENAME_NOREPLACE)` (atomic `link()`+`unlink()` fallback), and calls `fsync()` on parent directories before ACK. |
| `storage/chunk_store_fs.{hpp,cpp}` | Low-level filesystem durability helpers (`write_all_fd()`, `fsync_directory()`, `compute_file_sha256()`, `publish_no_replace()`, `quarantine_chunk_file()`). |

---

## Build Commands

Build both servers (plus client):
```bash
cmake -S src -B build && cmake --build build -j$(nproc)
```

Build only the control plane or data plane:
```bash
# Head server only
cmake -S src -B build-head -DDFG_BUILD_HEAD_SERVER=ON -DDFG_BUILD_CHUNK_SERVER=OFF -DDFG_BUILD_CLIENT=OFF
cmake --build build-head -j$(nproc)

# Chunk server only
cmake -S src -B build-chunk -DDFG_BUILD_HEAD_SERVER=OFF -DDFG_BUILD_CHUNK_SERVER=ON -DDFG_BUILD_CLIENT=OFF
cmake --build build-chunk -j$(nproc)
```

For protocol and design notes, see [Notes/rpc/main.md](../../Notes/rpc/main.md) and [Notes/data_flow/File_upload.md](../../Notes/data_flow/File_upload.md).
