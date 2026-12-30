#include "utils/crypto/sha256.hpp"

#include <cstring>
#include <openssl/evp.h>
#include <stdexcept>

namespace dfg::crypto {
namespace {

// Maps algorithm to its OpenSSL EVP_MD descriptor.
// Throws std::invalid_argument for unsupported values.
const EVP_MD* resolve_md(HashAlgorithm algorithm) {
    switch (algorithm) {
    case HashAlgorithm::Sha256:
        return EVP_sha256();
    case HashAlgorithm::Sha512:
        return EVP_sha512();
    }
    throw std::invalid_argument("Unsupported hash algorithm");
}

// Converts an ASCII hex digit (case-insensitive) to 0..15, or -1 if invalid.
int hex_nibble(char c) noexcept {
    if (c >= '0' && c <= '9')
        return c - '0';
    if (c >= 'a' && c <= 'f')
        return 10 + (c - 'a');
    if (c >= 'A' && c <= 'F')
        return 10 + (c - 'A');
    return -1;
}

// Computes an N-byte digest via IncrementalHasher and verifies output size.
// Throws std::runtime_error if OpenSSL fails or returns a different length.
template <std::size_t N>
std::array<uint8_t, N> compute_fixed_digest(HashAlgorithm algo,
                                            const void* data, std::size_t len) {
    IncrementalHasher hasher(algo);
    if (len > 0) {
        hasher.update(data, len);
    }
    std::vector<uint8_t> raw = hasher.finalize();
    if (raw.size() != N) {
        throw std::runtime_error("Unexpected digest length from EVP");
    }
    std::array<uint8_t, N> out{};
    std::memcpy(out.data(), raw.data(), N);
    return out;
}

// Parses an exact-length (2 * N) ASCII hex string into N bytes.
// Returns std::nullopt on length mismatch or invalid hex characters.
template <std::size_t N>
std::optional<std::array<uint8_t, N>> parse_fixed_hex(std::string_view hex) {
    if (hex.size() != N * 2) {
        return std::nullopt;
    }
    std::array<uint8_t, N> out{};
    for (std::size_t i = 0; i < N; ++i) {
        const int hi = hex_nibble(hex[2 * i]);
        const int lo = hex_nibble(hex[2 * i + 1]);
        if (hi < 0 || lo < 0) {
            return std::nullopt;
        }
        out[i] = static_cast<uint8_t>((hi << 4) | lo);
    }
    return out;
}

} // namespace

// Owns the underlying OpenSSL EVP_MD_CTX handle for IncrementalHasher.
struct IncrementalHasher::Impl {
    EVP_MD_CTX* ctx = nullptr;

    // Allocates and initializes a new EVP_MD_CTX for algo.
    // Throws std::invalid_argument or std::runtime_error on failure.
    explicit Impl(HashAlgorithm algo) : ctx(EVP_MD_CTX_new()) {
        if (!ctx) {
            throw std::runtime_error("EVP_MD_CTX_new failed");
        }
        if (EVP_DigestInit_ex(ctx, resolve_md(algo), nullptr) != 1) {
            EVP_MD_CTX_free(ctx);
            ctx = nullptr;
            throw std::runtime_error("EVP_DigestInit_ex failed");
        }
    }

    // Takes ownership of an already-allocated EVP_MD_CTX.
    explicit Impl(EVP_MD_CTX* existing_ctx) : ctx(existing_ctx) {}

    ~Impl() {
        if (ctx) {
            EVP_MD_CTX_free(ctx);
        }
    }
};

IncrementalHasher::IncrementalHasher(HashAlgorithm algorithm)
    : algorithm_(algorithm), impl_(std::make_unique<Impl>(algorithm)) {
}

IncrementalHasher::~IncrementalHasher() = default;
IncrementalHasher::IncrementalHasher(IncrementalHasher&& other) noexcept =
    default;
IncrementalHasher&
IncrementalHasher::operator=(IncrementalHasher&& other) noexcept = default;

void IncrementalHasher::update(const void* data, std::size_t len) {
    if (len == 0) {
        return;
    }
    if (!impl_ || !impl_->ctx) {
        throw std::logic_error("IncrementalHasher is in a moved-from state");
    }
    if (EVP_DigestUpdate(impl_->ctx, data, len) != 1) {
        throw std::runtime_error("EVP_DigestUpdate failed");
    }
}

std::vector<uint8_t> IncrementalHasher::finalize() {
    if (!impl_ || !impl_->ctx) {
        throw std::logic_error("IncrementalHasher is in a moved-from state");
    }
    std::vector<uint8_t> digest(EVP_MAX_MD_SIZE);
    unsigned int out_len = 0;
    if (EVP_DigestFinal_ex(impl_->ctx, digest.data(), &out_len) != 1) {
        throw std::runtime_error("EVP_DigestFinal_ex failed");
    }
    digest.resize(out_len);
    return digest;
}

void IncrementalHasher::reset() {
    if (!impl_ || !impl_->ctx) {
        impl_ = std::make_unique<Impl>(algorithm_);
        return;
    }
    if (EVP_DigestInit_ex(impl_->ctx, resolve_md(algorithm_), nullptr) != 1) {
        throw std::runtime_error("EVP_DigestInit_ex reset failed");
    }
}

IncrementalHasher IncrementalHasher::clone() const {
    if (!impl_ || !impl_->ctx) {
        throw std::logic_error("IncrementalHasher is in a moved-from state");
    }
    EVP_MD_CTX* copy = EVP_MD_CTX_new();
    if (!copy) {
        throw std::runtime_error("EVP_MD_CTX_new failed during clone");
    }
    if (EVP_MD_CTX_copy_ex(copy, impl_->ctx) != 1) {
        EVP_MD_CTX_free(copy);
        throw std::runtime_error("EVP_MD_CTX_copy_ex failed");
    }
    IncrementalHasher out(algorithm_);
    out.impl_ = std::make_unique<Impl>(copy);
    return out;
}

Sha256Digest sha256(const void* data, std::size_t len) {
    return compute_fixed_digest<SHA256_DIGEST_LEN>(HashAlgorithm::Sha256, data,
                                                   len);
}

Sha256Digest sha256(const std::vector<uint8_t>& data) {
    return sha256(data.data(), data.size());
}

Sha512Digest sha512(const void* data, std::size_t len) {
    return compute_fixed_digest<SHA512_DIGEST_LEN>(HashAlgorithm::Sha512, data,
                                                   len);
}

Sha512Digest sha512(const std::vector<uint8_t>& data) {
    return sha512(data.data(), data.size());
}

std::string digest_to_hex(const uint8_t* data, std::size_t len) {
    static constexpr char kHex[] = "0123456789abcdef";
    std::string hex;
    hex.reserve(len * 2);
    for (std::size_t i = 0; i < len; ++i) {
        const uint8_t b = data[i];
        hex.push_back(kHex[(b >> 4) & 0x0F]);
        hex.push_back(kHex[b & 0x0F]);
    }
    return hex;
}

std::string digest_to_hex(const Sha256Digest& digest) {
    return digest_to_hex(digest.data(), digest.size());
}

std::string digest_to_hex(const Sha512Digest& digest) {
    return digest_to_hex(digest.data(), digest.size());
}

std::optional<Sha256Digest> hex_to_sha256(std::string_view hex) {
    return parse_fixed_hex<SHA256_DIGEST_LEN>(hex);
}

std::optional<Sha512Digest> hex_to_sha512(std::string_view hex) {
    return parse_fixed_hex<SHA512_DIGEST_LEN>(hex);
}

std::string sha256_hex(const void* data, std::size_t len) {
    return digest_to_hex(sha256(data, len));
}

std::string sha256_hex(const std::vector<uint8_t>& data) {
    return sha256_hex(data.data(), data.size());
}

std::string sha512_hex(const void* data, std::size_t len) {
    return digest_to_hex(sha512(data, len));
}

std::string sha512_hex(const std::vector<uint8_t>& data) {
    return sha512_hex(data.data(), data.size());
}

} // namespace dfg::crypto
