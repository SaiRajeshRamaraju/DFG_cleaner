# DFG RPC Protocol Specification

All multi-byte integers are encoded in **big-endian (network byte order)**. Strings are length-prefixed as `uint32_t length + raw bytes`.

Source of truth: [rpc_types.hpp](../../src/network/rpc/rpc_types.hpp) / [rpc_codec.cpp](../../src/network/rpc/rpc_codec.cpp) / [rpc_codec_data.cpp](../../src/network/rpc/rpc_codec_data.cpp) / [rpc_frame.cpp](../../src/network/rpc/rpc_frame.cpp).

---

## Wire Frame Header (`MessageHeader`, 16 bytes)

| Offset | Size (bytes) | Field | Value / Description |
| --- | --- | --- | --- |
| `0` | `4` | `magic` | `0xDF610026` |
| `4` | `1` | `version` | `1` (`DFG_PROTOCOL_VERSION`) |
| `5` | `1` | `msg_type` | Command opcode from the table below |
| `6` | `2` | `flags` | Reserved (`0`) |
| `8` | `8` | `payload_len` | Number of payload bytes following this header |

Default limits:
- `SMALL_CHUNK_SIZE`: `16 MiB` (`16,777,216` bytes, files `<= 1 GiB`)
- `LARGE_CHUNK_SIZE`: `64 MiB` (`67,108,864` bytes, files `> 1 GiB`)
- `LARGE_FILE_THRESHOLD`: `1 GiB` (`1,073,741,824` bytes)
- `DEFAULT_MANIFEST_BATCH_SIZE`: `4,096` SHA-256 digests (`128 KiB` raw)
- `MAX_CONTROL_PAYLOAD_LEN`: `16 MiB`
- `MAX_CHUNK_PAYLOAD_LEN`: `64 MiB`

---

## DFG RPC Command Table

| Command Name | `msg_type` ID | Direction / Target | Payload Structure | What it Does |
| --- | --- | --- | --- | --- |
| **`PING`** | `0x00` | Any → Either | None (`payload_len = 0`) | Instant liveness check to verify node availability. |
| **`PONG`** | `0x01` | Either → Caller | None (`payload_len = 0`) | Immediate acknowledgment of `PING`. |
| **`GET_SERVER_CONFIG`** | `0x02` | Client → Head Server | `file_size_bytes` (`u64` optional size hint) | Queries server-owned upload parameters before single-pass file hashing. |
| **`SERVER_CONFIG_RESP`** | `0x03` | Head Server → Client | `chunk_size_bytes` (`u64`) + `max_manifest_batch_size` (`u32`) + `max_parallel_connections` (`u32`) + `max_chunk_size_bytes` (`u64`) | Returns server-selected chunk size (`16 MiB` for `<= 1 GiB`, `64 MiB` for `> 1 GiB`, or explicit override) and limits. |
| **`HEARTBEAT`** | `0x04` | Node → Head / LB | `node_id` (string) | Liveness-only heartbeat sent by the shared `HeartbeatClient` thread (e.g. chunk server to head, or future head to LB/cluster). |
| **`HEARTBEAT_ACK`** | `0x05` | Head / LB → Node | `registered` (`u8` bool) + `next_interval_ms` (`u32`) | Confirms node liveness and cadence; `registered=false` tells the sender to re-register immediately (e.g. after target restart). |
| **`REGISTER_UPLOAD`** | `0x10` | Client → Head Server | `file_name` (string) + `file_size_bytes` (`u64`) + `file_hash` (64B SHA-512) + `chunk_count` (`u64`) + `chunk_size_bytes` (`u64`) + `file_hash_algo` (`u8`) + `chunk_hash_algo` (`u8`) | Reserves filename globally, elects a single active uploader per SHA-512, or attaches a dedup/waiting alias. |
| **`REGISTER_UPLOAD_ACK`** | `0x11` | Head Server → Client | `outcome` (`u8`: `RegisterOutcome`) + `state` (`u8`: `ContentState`) + `file_hash` (64B) + `assigned_head_id` (string) + `chunk_size_bytes` (`u64`) + `chunk_count` (`u64`) | Confirms registration, resume, committed dedup link, or waiting alias state. |
| **`GET_METADATA`** | `0x12` | Client → Head Server | `file_name` (string) | Requests chunk map and replica endpoints for a **committed** file. |
| **`METADATA_RESP`** | `0x13` | Head Server → Client | `file_name` (string) + `file_hash` (64B) + `file_size_bytes` (`u64`) + `chunk_size_bytes` (`u64`) + `chunk_count` (`u32`) + `[chunk_index (u64), expected_size (u64), expected_sha256 (32B), replica_count (u16), [node_id, host, port]]` | Returns ordered chunk metadata and replica endpoints for download. |
| **`REGISTER_MANIFEST_PART`** | `0x14` | Client → Head Server | `file_hash` (64B) + `start_chunk_index` (`u64`) + `hash_count` (`u32`) + `chunk_hashes` (`32B * hash_count`) | Registers an out-of-order, idempotent batch of per-chunk SHA-256 digests; conflicts reject the whole batch atomically. |
| **`REGISTER_MANIFEST_PART_ACK`** | `0x15` | Head Server → Client | `file_hash` (64B) + `registered_count` (`u64`) + `total_chunk_count` (`u64`) | Confirms the manifest batch was recorded and reports registration progress. |
| **`FINALIZE_MANIFEST`** | `0x16` | Client → Head Server | `file_hash` (64B) | Requests sealing the manifest once all expected chunk digests are registered. |
| **`FINALIZE_MANIFEST_ACK`** | `0x17` | Head Server → Client | `file_hash` (64B) + `state` (`u8`: `ContentState`) + `chunk_count` (`u64`) | Confirms the manifest is immutable and content is ready for chunk uploads (`READY_FOR_UPLOAD`). |
| **`GET_UPLOAD_STATUS`** | `0x18` | Client → Head Server | `file_hash` (64B) | Queries upload/verification state, missing manifest ranges, and missing chunks for resume or polling. |
| **`UPLOAD_STATUS_RESP`** | `0x19` | Head Server → Client | `file_hash` (64B) + `state` (`u8`) + `chunk_count` (`u64`) + `accepted_count` (`u64`) + `missing_manifest_ranges` (`u32` + `[start (u64), count (u64)]`) + `missing_chunks` (`u32` + `[start (u64), count (u64)]`) + `message` (string) | Returns authoritative progress, missing ranges, and verification status/failure reason. |
| **`COMPLETE_UPLOAD`** | `0x1A` | Client → Head Server | `file_hash` (64B) | Idempotently triggers asynchronous ordered whole-file SHA-512 verification and commit. |
| **`COMPLETE_UPLOAD_ACK`** | `0x1B` | Head Server → Client | `file_hash` (64B) + `state` (`u8`: `ContentState`) | Acknowledges completion request with current content state (typically `VERIFYING` or `COMMITTED`). |
| **`LIST_FILES`** | `0x1C` | Client → Head Server | `limit` (`u32`) + `cursor` (string) | Requests a cursor-paginated list of committed files. |
| **`LIST_FILES_RESP`** | `0x1D` | Head Server → Client | `count` (`u32`) + `[file_name (string), file_hash (64B), file_size_bytes (u64)]` + `next_cursor` (string) | Returns committed filenames, SHA-512 digests, sizes, and next pagination cursor. |
| **`REGISTER_NODE`** | `0x1E` | Chunk Server → Head Server | `node_id` (string) + `host` (string) + `port` (`u16`) | Registers a chunk server endpoint under a stable node ID. |
| **`REGISTER_NODE_ACK`** | `0x1F` | Head Server → Chunk Server | `accepted` (`u8` bool) + `node_id` (string) | Confirms chunk server registration. |
| **`UPLOAD_CHUNK`** | `0x20` | Client → Head Server | **88B prefix:** `file_hash` (64B SHA-512, first field) + `order_id` (`u64`) + `file_size` (`u64`) + `chunk_size` (`u64`) + **raw `data` (`chunk_size` bytes)** | Client streams a chunk to the assigned head server; validated against the immutable manifest and forwarded via Linux `pipe2()`/`splice()`/`tee()`. |
| **`UPLOAD_ACK`** | `0x21` | Head Server → Client | `file_hash` (64B) + `chunk_index` (`u64`) + `accepted_replicas` (`u32`) | Sent **only after** all required replicas report durable acceptance and metadata commit succeeds. |
| **`CHUNK_REPLICATION`** | `0x22` | Head Server → Chunk Server | **120B prefix:** `file_hash` (64B) + `order_id` (`u64`) + `expected_sha256` (32B) + `file_size` (`u64`) + `chunk_size` (`u64`) + **raw `data` (`chunk_size` bytes)** | Head server streams chunk bytes to target chunk server(s) for verification and durable atomic no-replace storage. |
| **`CHUNK_ACCEPTED`** | `0x23` | Chunk Server → Head Server | `file_hash` (64B) + `chunk_index` (`u64`) + `verified_sha256` (32B) | Confirms the chunk passed SHA-256 verification, `fdatasync()`, atomic no-replace publish, and directory `fsync()`. |
| **`DOWNLOAD_CHUNK`** | `0x24` | Client or Head → Chunk Server | `file_hash` (64B) + `chunk_index` (`u64`) | Requests raw chunk bytes keyed by `(file_hash, chunk_index)`. |
| **`DOWNLOAD_RESP`** | `0x25` | Chunk Server → Caller | **8B prefix:** `chunk_len` (`u64`) + **raw `data` (`chunk_len` bytes)** | Streams the stored chunk back via Linux `sendfile()`. |
| **`CHUNK_ALREADY_PRESENT`** | `0x26` | Chunk Server → Head Server | `file_hash` (64B) + `chunk_index` (`u64`) + `verified_sha256` (32B) | Idempotent acknowledgment when an identical verified durable chunk already exists on disk. |
| **`REPAIR_CHUNK`** | `0x27` | Head Server → Chunk Server | `file_hash` (64B) + `chunk_index` (`u64`) + `expected_sha256` (32B) + `expected_size` (`u64`) + `source_host` (string) + `source_port` (`u16`) | Instructs a chunk server to pull a chunk from a verified peer, recompute SHA-256, and durably store it. Replies `CHUNK_ACCEPTED` / `CHUNK_ALREADY_PRESENT` / `ERROR_RESP`. |
| **`DELETE_CHUNK`** | `0x28` | Head Server → Chunk Server | `file_hash` (64B) + `chunk_index` (`u64`) | Idempotently deletes a physical chunk file for garbage collection. |
| **`DELETE_CHUNK_ACK`** | `0x29` | Chunk Server → Head Server | None (`payload_len = 0`) | Confirms physical chunk deletion completed (or chunk was already absent). |
| **`DELETE_FILE`** | `0x30` | Client → Head Server | `file_name` (string) | Removes a filename alias without deleting underlying content while other references remain. |
| **`DELETE_ACK`** | `0x31` | Head Server → Client | `file_name` (string) + `gc_eligible` (`u8` bool) | Confirms alias removal and reports whether content is now eligible for GC. |
| **`FILE_ALREADY_EXISTS`** | `0xF0` | Head Server → Client | `ErrorPayload`: `code` (`u16`) + `message` (string) | Filename conflicts with a committed file or an incomplete registration with a different SHA-512. |
| **`SERVER_BUSY`** | `0xF1` | Either → Caller | `ErrorPayload`: `code` (`u16`) + `message` (string) | Admission/queue capacity limit reached; caller should retry with backoff. |
| **`METADATA_UNAVAILABLE`** | `0xF2` | Head Server → Client | `ErrorPayload`: `code` (`u16`) + `message` (string) | Shared metadata store is unavailable (reserved for Redis outage handling; see `TODO(redis)`). |
| **`ERROR_RESP`** | `0xFF` | Either → Caller | `ErrorPayload`: `code` (`u16`: `ErrorCode`) + `message` (string) | Standardized failure response for invalid frames, conflicts, checksum/size mismatches, missing resources, or storage/replica errors. |

---

## Opcode Ranges

| Prefix | Category |
| --- | --- |
| `0x0_` | Node liveness and server config discovery |
| `0x1_` | Control-plane metadata, upload coordination, and node registration |
| `0x2_` | Chunk transfer, replication, repair, and physical deletion |
| `0x3_` | File lifecycle (filename alias deletion) |
| `0xF_` | Structured error and backpressure responses |

---

## Supporting Enums

### `HashAlgorithm` (`uint8_t`)
- `1` = `Sha256` (32 bytes, per-chunk integrity)
- `2` = `Sha512` (64 bytes, whole-file identity and end-to-end integrity)

### `RegisterOutcome` (`uint8_t`)
- `1` = `Created` - new content record created; caller elected active uploader
- `2` = `Resumed` - idempotent retry of existing incomplete registration
- `3` = `DedupCommitted` - new filename linked to already-`COMMITTED` content (no upload needed)
- `4` = `WaitingForContent` - new filename attached to an in-progress upload (visible once `COMMITTED`)

### `ContentState` (`uint8_t`)
- `1` = `RegisteringManifest`
- `2` = `ReadyForUpload`
- `3` = `Uploading`
- `4` = `Verifying`
- `5` = `Committed`
- `6` = `VerificationFailed`
- `7` = `Expired`
- `8` = `GcEligible`
- `9` = `Deleting`
- `10` = `Deleted`

### `ErrorCode` (`uint16_t`)
- `0` = `Ok`
- `1` = `InvalidFrame`
- `2` = `InvalidMetadata`
- `3` = `Conflict`
- `4` = `NotFound`
- `5` = `ManifestIncomplete`
- `6` = `ChecksumMismatch`
- `7` = `SizeMismatch`
- `8` = `StorageError`
- `9` = `ReplicaFailure`
- `10` = `ServerBusy`
- `11` = `MetadataUnavailable`
- `12` = `InternalError`
