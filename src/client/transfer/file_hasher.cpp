#include "client/transfer/file_hasher.hpp"

#include <algorithm>
#include <cerrno>
#include <cstring>
#include <fcntl.h>
#include <unistd.h>

namespace dfg::client {
namespace {
constexpr std::size_t kIoBufSize = 65536;
} // namespace

bool compute_file_hashes(
    const std::string& path, uint64_t chunk_size, uint64_t& file_size_out,
    dfg::crypto::Sha512Digest& file_hash_out,
    std::vector<dfg::crypto::Sha256Digest>& chunk_hashes_out,
    std::string& error_out) {
    file_size_out = 0;
    chunk_hashes_out.clear();

    if (chunk_size == 0) {
        error_out = "chunk_size must be positive";
        return false;
    }

    const int fd = ::open(path.c_str(), O_RDONLY | O_CLOEXEC);
    if (fd < 0) {
        error_out = "cannot open file: " + path;
        return false;
    }

    try {
        dfg::crypto::IncrementalHasher file_hasher(
            dfg::crypto::HashAlgorithm::Sha512);
        dfg::crypto::IncrementalHasher chunk_hasher(
            dfg::crypto::HashAlgorithm::Sha256);
        uint64_t chunk_bytes = 0;
        uint8_t buf[kIoBufSize];

        while (true) {
            const std::size_t want = static_cast<std::size_t>(
                std::min<uint64_t>(sizeof(buf), chunk_size - chunk_bytes));
            const ssize_t n = ::read(fd, buf, want);
            if (n > 0) {
                const auto got = static_cast<std::size_t>(n);
                file_hasher.update(buf, got);
                chunk_hasher.update(buf, got);
                file_size_out += got;
                chunk_bytes += got;

                if (chunk_bytes == chunk_size) {
                    const auto d = chunk_hasher.finalize();
                    dfg::crypto::Sha256Digest ch{};
                    std::memcpy(ch.data(), d.data(), ch.size());
                    chunk_hashes_out.push_back(ch);
                    chunk_hasher.reset();
                    chunk_bytes = 0;
                }
                continue;
            }
            if (n == 0)
                break;
            if (errno == EINTR)
                continue;
            ::close(fd);
            error_out = "failed reading file during hashing";
            return false;
        }

        if (chunk_bytes > 0) {
            const auto d = chunk_hasher.finalize();
            dfg::crypto::Sha256Digest ch{};
            std::memcpy(ch.data(), d.data(), ch.size());
            chunk_hashes_out.push_back(ch);
        }

        const auto fd_raw = file_hasher.finalize();
        std::memcpy(file_hash_out.data(), fd_raw.data(), file_hash_out.size());
        ::close(fd);
        return true;
    } catch (const std::exception& e) {
        ::close(fd);
        error_out = e.what();
        return false;
    }
}

} // namespace dfg::client
