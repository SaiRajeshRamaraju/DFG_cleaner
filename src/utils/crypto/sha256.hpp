#pragma once

#include <array>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

namespace dfg::crypto {

constexpr std::size_t SHA256_DIGEST_LEN = 32;
constexpr std::size_t SHA512_DIGEST_LEN = 64;

using Sha256Digest = std::array<uint8_t, SHA256_DIGEST_LEN>;
using Sha512Digest = std::array<uint8_t, SHA512_DIGEST_LEN>;

// Digest algorithms supported by IncrementalHasher.
enum class HashAlgorithm : uint8_t {
    Sha256 = 1,
    Sha512 = 2
};

// RAII incremental digest computer backed by OpenSSL EVP.
// Non-copyable (use clone()), movable, and not safe for concurrent calls on
// the same instance.
class IncrementalHasher {
public:
    // Initializes a new hashing context for algorithm.
    // Throws std::invalid_argument for unsupported algorithms or
    // std::runtime_error if OpenSSL initialization fails.
    explicit IncrementalHasher(HashAlgorithm algorithm);
    ~IncrementalHasher();

    IncrementalHasher(const IncrementalHasher&) = delete;
    IncrementalHasher& operator=(const IncrementalHasher&) = delete;
    IncrementalHasher(IncrementalHasher&& other) noexcept;
    IncrementalHasher& operator=(IncrementalHasher&& other) noexcept;

    // Feeds len bytes from data into the digest; no-op when len == 0.
    // Throws std::logic_error if moved-from, or std::runtime_error on OpenSSL
    // failure.
    void update(const void* data, std::size_t len);
    // Finalizes and returns the raw digest bytes.
    // Throws std::logic_error if moved-from, or std::runtime_error on OpenSSL
    // failure.
    std::vector<uint8_t> finalize();
    // Resets the context for a new digest with the same algorithm.
    // Reinitializes moved-from instances; throws std::runtime_error on error.
    void reset();
    // Returns an independent copy of the current hashing state.
    // Throws std::logic_error if moved-from, or std::runtime_error on error.
    [[nodiscard]] IncrementalHasher clone() const;

    // Returns the hash algorithm configured for this hasher.
    [[nodiscard]] HashAlgorithm algorithm() const noexcept {
        return algorithm_;
    }

private:
    struct Impl;
    HashAlgorithm algorithm_;
    std::unique_ptr<Impl> impl_;
};

// Computes the raw SHA-256 digest of the given buffer or byte vector.
// Throws std::runtime_error on OpenSSL failure.
Sha256Digest sha256(const void* data, std::size_t len);
Sha256Digest sha256(const std::vector<uint8_t>& data);
// Computes the raw SHA-512 digest of the given buffer or byte vector.
// Throws std::runtime_error on OpenSSL failure.
Sha512Digest sha512(const void* data, std::size_t len);
Sha512Digest sha512(const std::vector<uint8_t>& data);

// Encodes raw bytes or a fixed digest as lowercase hexadecimal text.
std::string digest_to_hex(const uint8_t* data, std::size_t len);
std::string digest_to_hex(const Sha256Digest& digest);
std::string digest_to_hex(const Sha512Digest& digest);

// Decodes a 64-character hex string (case-insensitive) into a SHA-256 digest,
// returning std::nullopt on wrong length or invalid hex characters.
std::optional<Sha256Digest> hex_to_sha256(std::string_view hex);
// Decodes a 128-character hex string (case-insensitive) into a SHA-512 digest,
// returning std::nullopt on wrong length or invalid hex characters.
std::optional<Sha512Digest> hex_to_sha512(std::string_view hex);

// Computes the lowercase hex SHA-256 digest of the buffer or byte vector.
// Throws std::runtime_error on OpenSSL failure.
std::string sha256_hex(const void* data, std::size_t len);
std::string sha256_hex(const std::vector<uint8_t>& data);
// Computes the lowercase hex SHA-512 digest of the buffer or byte vector.
// Throws std::runtime_error on OpenSSL failure.
std::string sha512_hex(const void* data, std::size_t len);
std::string sha512_hex(const std::vector<uint8_t>& data);

} // namespace dfg::crypto
