#pragma once

#include "utils/crypto/sha256.hpp"

#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <string>

namespace dfg::storage {

using dfg::crypto::Sha256Digest;

// Writes all len bytes from data to fd, retrying on EINTR.
// Returns false on write error or zero progress.
bool write_all_fd(int fd, const void* data, std::size_t len) noexcept;

// Opens dir_path and calls fsync(), preserving fsync()'s errno on failure.
// Returns true on success.
bool fsync_directory(const std::filesystem::path& dir_path) noexcept;

// Streams path in 64 KiB reads to compute its SHA-256 digest and byte size.
// Sets *errno_out (if non-null) on failure and returns false.
bool compute_file_sha256(const std::filesystem::path& path,
                         Sha256Digest& digest_out, uint64_t& size_out,
                         int* errno_out = nullptr) noexcept;

// Atomically moves tmp_path to dst_path without overwriting via renameat2
// (RENAME_NOREPLACE), falling back to link()+unlink() on ENOSYS/EINVAL.
// Sets already_exists_out on EEXIST and errno_out on error; true on publish.
bool publish_no_replace(const std::filesystem::path& tmp_path,
                        const std::filesystem::path& dst_path,
                        bool& already_exists_out, int& errno_out) noexcept;

// Moves a corrupted published chunk into quarantine_dir without deleting it
// and fsyncs quarantine_dir. Returns true with existed_out=false if src_path
// disappeared concurrently (ENOENT).
bool quarantine_chunk_file(const std::filesystem::path& src_path,
                           const std::filesystem::path& quarantine_dir,
                           const std::string& file_hash_hex,
                           uint64_t chunk_index,
                           std::filesystem::path& quarantined_path_out,
                           bool& existed_out, std::string& error_out) noexcept;

} // namespace dfg::storage
