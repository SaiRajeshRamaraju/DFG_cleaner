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

enum class ChunkWriteStatus {
    Accepted,
    AlreadyPresent,
    SizeMismatch,
    ChecksumMismatch,
    Conflict,
    IoError
};

struct ChunkWriteOutcome {
    ChunkWriteStatus status = ChunkWriteStatus::IoError;
    Sha256Digest verified_sha256{};
    std::string error_message;
};

/**
 * RAII read handle exposing a regular file descriptor for zero-copy
 * `sendfile()`.
 */
class ChunkReadHandle {
public:
    ChunkReadHandle() noexcept = default;
    ChunkReadHandle(int fd, uint64_t size) noexcept : fd_(fd), size_(size) {}
    ~ChunkReadHandle();

    ChunkReadHandle(const ChunkReadHandle&) = delete;
    ChunkReadHandle& operator=(const ChunkReadHandle&) = delete;
    ChunkReadHandle(ChunkReadHandle&& other) noexcept;
    ChunkReadHandle& operator=(ChunkReadHandle&& other) noexcept;

    [[nodiscard]] int fd() const noexcept { return fd_; }
    [[nodiscard]] uint64_t size() const noexcept { return size_; }
    [[nodiscard]] bool is_valid() const noexcept { return fd_ >= 0; }

    void close() noexcept;

private:
    int fd_ = -1;
    uint64_t size_ = 0;
};

/**
 * Streaming write session that writes to temporary storage, computes SHA-256
 *        incrementally, syncs data, and atomically publishes without
 * overwriting.
 */
class IChunkWriteSession {
public:
    virtual ~IChunkWriteSession() = default;
    virtual bool append(const void* data, std::size_t len) = 0;
    [[nodiscard]] virtual ChunkWriteOutcome commit() = 0;
    virtual void abort() noexcept = 0;
};

/**
 * Abstract chunk-storage interface keyed by `(file_hash_sha512, chunk_index)`.
 */
class IChunkStore {
public:
    virtual ~IChunkStore() = default;

    [[nodiscard]] virtual std::unique_ptr<IChunkWriteSession>
    begin_write(const Sha512Digest& file_hash, uint64_t chunk_index,
                const Sha256Digest& expected_sha256, uint64_t expected_size,
                bool quarantine_corrupt_on_conflict = false) = 0;

    [[nodiscard]] virtual std::optional<ChunkReadHandle>
    open_read(const Sha512Digest& file_hash, uint64_t chunk_index) const = 0;

    [[nodiscard]] virtual bool exists(const Sha512Digest& file_hash,
                                      uint64_t chunk_index) const = 0;

    virtual bool remove(const Sha512Digest& file_hash,
                        uint64_t chunk_index) = 0;
};

/**
 * Option-A physical layout: individual immutable files per chunk in a
 * hash-sharded directory tree:
 * `<base_dir>/<sha512[0..1]>/<sha512>/<chunk_index>.chunk`. Temp files live
 * under `<base_dir>/.tmp/` on the same filesystem for atomic no-replace
 * publication (`renameat2(..., RENAME_NOREPLACE)` / `link()` fallback). During
 * repair writes, a verified replacement may quarantine a corrupted file into
 * `<base_dir>/.quarantine/` before republishing.
 */
class FileChunkStore final : public IChunkStore {
public:
    explicit FileChunkStore(std::filesystem::path base_dir);

    [[nodiscard]] std::unique_ptr<IChunkWriteSession>
    begin_write(const Sha512Digest& file_hash, uint64_t chunk_index,
                const Sha256Digest& expected_sha256, uint64_t expected_size,
                bool quarantine_corrupt_on_conflict = false) override;

    [[nodiscard]] std::optional<ChunkReadHandle>
    open_read(const Sha512Digest& file_hash,
              uint64_t chunk_index) const override;

    [[nodiscard]] bool exists(const Sha512Digest& file_hash,
                              uint64_t chunk_index) const override;

    bool remove(const Sha512Digest& file_hash, uint64_t chunk_index) override;

    [[nodiscard]] std::filesystem::path
    chunk_path(const Sha512Digest& file_hash, uint64_t chunk_index) const;

    [[nodiscard]] const std::filesystem::path& base_dir() const noexcept {
        return base_dir_;
    }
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
