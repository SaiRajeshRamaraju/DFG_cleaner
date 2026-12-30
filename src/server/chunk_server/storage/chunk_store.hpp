#pragma once

#include "utils/crypto/sha256.hpp"

#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <memory>
#include <mutex>
#include <optional>
#include <string>

namespace dfg::storage {

using dfg::crypto::Sha256Digest;
using dfg::crypto::Sha512Digest;

// Outcome codes returned by IChunkWriteSession::commit().
enum class ChunkWriteStatus {
    Accepted,
    AlreadyPresent,
    SizeMismatch,
    ChecksumMismatch,
    Conflict,
    IoError
};

// Result of committing a chunk write; verified_sha256 is populated on
// Accepted/AlreadyPresent and error_message on failure.
struct ChunkWriteOutcome {
    ChunkWriteStatus status = ChunkWriteStatus::IoError;
    Sha256Digest verified_sha256{};
    std::string error_message;
};

// Move-only RAII handle owning a regular file fd for zero-copy sendfile().
class ChunkReadHandle {
public:
    ChunkReadHandle() noexcept = default;

    // Takes ownership of fd and records its regular file size in bytes.
    ChunkReadHandle(int fd, uint64_t size) noexcept : fd_(fd), size_(size) {}

    // Closes the owned fd if valid.
    ~ChunkReadHandle();

    ChunkReadHandle(const ChunkReadHandle&) = delete;
    ChunkReadHandle& operator=(const ChunkReadHandle&) = delete;

    // Transfers fd ownership, leaving other invalid (fd=-1, size=0).
    ChunkReadHandle(ChunkReadHandle&& other) noexcept;

    // Closes any currently owned fd and transfers ownership from other.
    ChunkReadHandle& operator=(ChunkReadHandle&& other) noexcept;

    // Returns the raw fd without releasing ownership, or -1 if invalid.
    [[nodiscard]] int fd() const noexcept { return fd_; }

    // Returns the regular file size in bytes (0 when invalid).
    [[nodiscard]] uint64_t size() const noexcept { return size_; }

    // Returns true if the handle owns an open file descriptor.
    [[nodiscard]] bool is_valid() const noexcept { return fd_ >= 0; }

    // Closes the owned fd and resets size to 0; safe to call repeatedly.
    void close() noexcept;

private:
    int fd_ = -1;
    uint64_t size_ = 0;
};

// Streaming write session writing to temp storage, computing SHA-256
// incrementally, syncing data, and atomically publishing without overwriting.
class IChunkWriteSession {
public:
    virtual ~IChunkWriteSession() = default;

    // Appends len bytes and updates the running SHA-256.
    // Returns false if finished, invalid, past expected_size, or I/O fails.
    virtual bool append(const void* data, std::size_t len) = 0;

    // Verifies size and SHA-256, syncs data, and atomically publishes.
    // Finalizes the session and returns the write outcome.
    [[nodiscard]] virtual ChunkWriteOutcome commit() = 0;

    // Closes and removes temp storage if not yet finished; idempotent.
    virtual void abort() noexcept = 0;
};

// Abstract chunk store keyed by (file_hash_sha512, chunk_index).
class IChunkStore {
public:
    virtual ~IChunkStore() = default;

    // Opens a write session checked against expected_sha256 and expected_size.
    // If quarantine_corrupt_on_conflict is true, a conflicting existing file
    // is quarantined before republishing. Returns null on setup failure.
    [[nodiscard]] virtual std::unique_ptr<IChunkWriteSession>
    begin_write(const Sha512Digest& file_hash, uint64_t chunk_index,
                const Sha256Digest& expected_sha256, uint64_t expected_size,
                bool quarantine_corrupt_on_conflict = false) = 0;

    // Opens an existing regular chunk file; returns std::nullopt if missing,
    // non-regular, or open fails.
    [[nodiscard]] virtual std::optional<ChunkReadHandle>
    open_read(const Sha512Digest& file_hash, uint64_t chunk_index) const = 0;

    // Returns true if the chunk exists as a regular file.
    [[nodiscard]] virtual bool exists(const Sha512Digest& file_hash,
                                      uint64_t chunk_index) const = 0;

    // Deletes the chunk if present. Returns true on removal or ENOENT.
    virtual bool remove(const Sha512Digest& file_hash,
                        uint64_t chunk_index) = 0;
};

// Hash-sharded chunk store with immutable per-chunk files at:
// <base_dir>/<sha512[0..1]>/<sha512>/<chunk_index>.chunk.
// Temp files live under <base_dir>/.tmp/ on the same filesystem for atomic
// no-replace publish (renameat2 RENAME_NOREPLACE, or link() fallback). Repair
// writes may move corrupt files into <base_dir>/.quarantine/. Thread-safe via
// dir_mutex_ (directory mutations) and repair_mutex_ (quarantine + recheck).
class FileChunkStore final : public IChunkStore {
public:
    // Creates base, .tmp, and .quarantine dirs and sweeps orphaned .tmp files.
    // Throws std::filesystem::filesystem_error if directory creation fails.
    explicit FileChunkStore(std::filesystem::path base_dir);

    // Creates an exclusive .tmp file; returns null if open() fails.
    [[nodiscard]] std::unique_ptr<IChunkWriteSession>
    begin_write(const Sha512Digest& file_hash, uint64_t chunk_index,
                const Sha256Digest& expected_sha256, uint64_t expected_size,
                bool quarantine_corrupt_on_conflict = false) override;

    // Opens the chunk file read-only after confirming it is a regular file.
    [[nodiscard]] std::optional<ChunkReadHandle>
    open_read(const Sha512Digest& file_hash,
              uint64_t chunk_index) const override;

    // Checks for a regular file at chunk_path(), returning false on errors.
    [[nodiscard]] bool exists(const Sha512Digest& file_hash,
                              uint64_t chunk_index) const override;

    // Unlinks the chunk under dir_mutex_, fsyncs its parent dir, and tries to
    // remove the empty file directory.
    bool remove(const Sha512Digest& file_hash, uint64_t chunk_index) override;

    // Returns <base_dir>/<sha512[0..1]>/<sha512>/<chunk_index>.chunk.
    [[nodiscard]] std::filesystem::path
    chunk_path(const Sha512Digest& file_hash, uint64_t chunk_index) const;

    // Returns the configured root storage directory.
    [[nodiscard]] const std::filesystem::path& base_dir() const noexcept {
        return base_dir_;
    }

    // Returns the quarantine directory (<base_dir>/.quarantine).
    [[nodiscard]] const std::filesystem::path& quarantine_dir() const noexcept {
        return quarantine_dir_;
    }

private:
    std::filesystem::path base_dir_;
    std::filesystem::path tmp_dir_;
    std::filesystem::path quarantine_dir_;
    std::mutex repair_mutex_;
    // Serializes directory create/publish/fsync/remove so parent dirs are
    // durable before ACK and remove() never races commit().
    std::mutex dir_mutex_;
};

} // namespace dfg::storage
