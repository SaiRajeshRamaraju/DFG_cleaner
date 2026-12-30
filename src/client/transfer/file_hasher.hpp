#pragma once

#include "utils/crypto/sha256.hpp"

#include <cstdint>
#include <string>
#include <vector>

namespace dfg::client {

// Computes whole-file SHA-512 and per-chunk SHA-256 digests in one streaming
// pass. Requires chunk_size > 0; resets file_size_out and chunk_hashes_out.
// Returns false and sets error_out on invalid input or I/O/hashing failure.
bool compute_file_hashes(
    const std::string& path, uint64_t chunk_size, uint64_t& file_size_out,
    dfg::crypto::Sha512Digest& file_hash_out,
    std::vector<dfg::crypto::Sha256Digest>& chunk_hashes_out,
    std::string& error_out);

} // namespace dfg::client
