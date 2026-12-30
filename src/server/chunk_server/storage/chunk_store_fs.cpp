#include "server/chunk_server/storage/chunk_store_fs.hpp"

#include <atomic>
#include <cerrno>
#include <chrono>
#include <cstring>
#include <fcntl.h>
#include <linux/fs.h>
#include <unistd.h>

namespace dfg::storage {
namespace {

std::atomic<uint64_t> g_quarantine_seq{0};

} // namespace

bool write_all_fd(int fd, const void* data, std::size_t len) noexcept {
    const auto* ptr = static_cast<const uint8_t*>(data);
    std::size_t remaining = len;
    while (remaining > 0) {
        const ssize_t n = ::write(fd, ptr, remaining);
        if (n > 0) {
            ptr += n;
            remaining -= static_cast<std::size_t>(n);
            continue;
        }
        if (n < 0 && errno == EINTR) {
            continue;
        }
        return false;
    }
    return true;
}

bool fsync_directory(const std::filesystem::path& dir_path) noexcept {
    const int dir_fd =
        ::open(dir_path.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    if (dir_fd < 0) {
        return false;
    }
    const int rc = ::fsync(dir_fd);
    const int saved_errno = errno;
    ::close(dir_fd);
    errno = saved_errno;
    return rc == 0;
}

bool compute_file_sha256(const std::filesystem::path& path,
                         Sha256Digest& digest_out, uint64_t& size_out,
                         int* errno_out) noexcept {
    size_out = 0;
    if (errno_out) {
        *errno_out = 0;
    }
    const int fd = ::open(path.c_str(), O_RDONLY | O_CLOEXEC);
    if (fd < 0) {
        if (errno_out) {
            *errno_out = errno;
        }
        return false;
    }

    try {
        dfg::crypto::IncrementalHasher hasher(
            dfg::crypto::HashAlgorithm::Sha256);
        uint8_t buf[65536];
        while (true) {
            const ssize_t n = ::read(fd, buf, sizeof(buf));
            if (n > 0) {
                hasher.update(buf, static_cast<std::size_t>(n));
                size_out += static_cast<uint64_t>(n);
                continue;
            }
            if (n == 0) {
                break;
            }
            if (errno == EINTR) {
                continue;
            }
            if (errno_out) {
                *errno_out = errno;
            }
            ::close(fd);
            return false;
        }
        const auto raw = hasher.finalize();
        if (raw.size() != digest_out.size()) {
            if (errno_out) {
                *errno_out = EIO;
            }
            ::close(fd);
            return false;
        }
        std::memcpy(digest_out.data(), raw.data(), digest_out.size());
        ::close(fd);
        return true;
    } catch (...) {
        if (errno_out) {
            *errno_out = EIO;
        }
        ::close(fd);
        return false;
    }
}

bool publish_no_replace(const std::filesystem::path& tmp_path,
                        const std::filesystem::path& dst_path,
                        bool& already_exists_out, int& errno_out) noexcept {
    already_exists_out = false;
    errno_out = 0;
    if (::renameat2(AT_FDCWD, tmp_path.c_str(), AT_FDCWD, dst_path.c_str(),
                    RENAME_NOREPLACE) == 0) {
        return true;
    }
    errno_out = errno;
    if (errno_out == EEXIST) {
        already_exists_out = true;
        return false;
    }
    if (errno_out == ENOSYS || errno_out == EINVAL) {
        // Portable POSIX atomic no-replace fallback.
        if (::link(tmp_path.c_str(), dst_path.c_str()) == 0) {
            ::unlink(tmp_path.c_str());
            errno_out = 0;
            return true;
        }
        errno_out = errno;
        if (errno_out == EEXIST) {
            already_exists_out = true;
        }
    }
    return false;
}

bool quarantine_chunk_file(const std::filesystem::path& src_path,
                           const std::filesystem::path& quarantine_dir,
                           const std::string& file_hash_hex,
                           uint64_t chunk_index,
                           std::filesystem::path& quarantined_path_out,
                           bool& existed_out, std::string& error_out) noexcept {
    existed_out = false;
    quarantined_path_out.clear();
    error_out.clear();

    try {
        std::error_code ec;
        std::filesystem::create_directories(quarantine_dir, ec);
        if (ec) {
            error_out = "failed to create quarantine dir: " + ec.message();
            return false;
        }

        const auto now_ms =
            std::chrono::duration_cast<std::chrono::milliseconds>(
                std::chrono::system_clock::now().time_since_epoch())
                .count();
        const uint64_t seq =
            g_quarantine_seq.fetch_add(1, std::memory_order_relaxed);
        const std::filesystem::path dst_path =
            quarantine_dir /
            (file_hash_hex + "_" + std::to_string(chunk_index) + "_" +
             std::to_string(::getpid()) + "_" + std::to_string(now_ms) + "_" +
             std::to_string(seq) + ".corrupt");

        if (::rename(src_path.c_str(), dst_path.c_str()) != 0) {
            const int err = errno;
            if (err == ENOENT) {
                return true;
            }
            error_out = "rename to quarantine failed: " +
                        std::string(std::strerror(err));
            return false;
        }

        existed_out = true;
        quarantined_path_out = dst_path;

        if (!fsync_directory(quarantine_dir)) {
            error_out = "fsync on quarantine dir failed: " +
                        std::string(std::strerror(errno));
            return false;
        }
        return true;
    } catch (const std::exception& e) {
        error_out = e.what();
        return false;
    }
}

} // namespace dfg::storage
