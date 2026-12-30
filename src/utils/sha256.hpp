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

enum class HashAlgorithm : uint8_t {
    Sha256 = 1,
    Sha512 = 2
};

/**
 * RAII incremental digest computer backed by OpenSSL EVP.
 */
class IncrementalHasher {
public:
    explicit IncrementalHasher(HashAlgorithm algorithm);
    ~IncrementalHasher();

    IncrementalHasher(const IncrementalHasher&) = delete;
    IncrementalHasher& operator=(const IncrementalHasher&) = delete;
    IncrementalHasher(IncrementalHasher&& other) noexcept;
    IncrementalHasher& operator=(IncrementalHasher&& other) noexcept;

    void update(const void* data, std::size_t len);
    std::vector<uint8_t> finalize();
    void reset();
    [[nodiscard]] IncrementalHasher clone() const;

    [[nodiscard]] HashAlgorithm algorithm() const noexcept {
        return algorithm_;
    }

private:
    struct Impl;
    HashAlgorithm algorithm_;
    std::unique_ptr<Impl> impl_;
};

Sha256Digest sha256(const void* data, std::size_t len);
Sha256Digest sha256(const std::vector<uint8_t>& data);
Sha512Digest sha512(const void* data, std::size_t len);
Sha512Digest sha512(const std::vector<uint8_t>& data);

std::string digest_to_hex(const uint8_t* data, std::size_t len);
std::string digest_to_hex(const Sha256Digest& digest);
std::string digest_to_hex(const Sha512Digest& digest);

std::optional<Sha256Digest> hex_to_sha256(std::string_view hex);
std::optional<Sha512Digest> hex_to_sha512(std::string_view hex);

std::string sha256_hex(const void* data, std::size_t len);
std::string sha256_hex(const std::vector<uint8_t>& data);
std::string sha512_hex(const void* data, std::size_t len);
std::string sha512_hex(const std::vector<uint8_t>& data);

} // namespace dfg::crypto
