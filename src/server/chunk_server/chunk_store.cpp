#include "chunk_store.hpp"

#include <atomic>
#include <cerrno>
#include <cstdio>
#include <cstring>
#include <fcntl.h>
#include <linux/fs.h>
#include <sys/stat.h>
#include <unistd.h>
#include <utility>

namespace dfg::storage {
namespace {

std::atomic<uint64_t> g_temp_seq{0};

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
    const int dir_fd = ::open(dir_path.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    if (dir_fd < 0) {
        return false;
    }
    const int rc = ::fsync(dir_fd);
    ::close(dir_fd);
    return rc == 0;
}

bool compute_file_sha256(const std::filesystem::path& path,
                         Sha256Digest& digest_out,
                         uint64_t& size_out) noexcept {
    size_out = 0;
    const int fd = ::open(path.c_str(), O_RDONLY | O_CLOEXEC);
    if (fd < 0) {
        return false;
    }

    try {
        dfg::crypto::IncrementalHasher hasher(dfg::crypto::HashAlgorithm::Sha256);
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
            ::close(fd);
            return false;
        }
        const auto raw = hasher.finalize();
        if (raw.size() != digest_out.size()) {
            ::close(fd);
            return false;
        }
        std::memcpy(digest_out.data(), raw.data(), digest_out.size());
        ::close(fd);
        return true;
    } catch (...) {
        ::close(fd);
        return false;
    }
}

bool publish_no_replace(const std::filesystem::path& tmp_path,
                        const std::filesystem::path& dst_path,
                        bool& already_exists_out) noexcept {
    already_exists_out = false;
    if (::renameat2(AT_FDCWD, tmp_path.c_str(), AT_FDCWD, dst_path.c_str(), RENAME_NOREPLACE) == 0) {
        return true;
    }
    if (errno == EEXIST) {
        already_exists_out = true;
        return false;
    }
    if (errno == ENOSYS || errno == EINVAL) {
        // Portable POSIX atomic no-replace fallback.
        if (::link(tmp_path.c_str(), dst_path.c_str()) == 0) {
            ::unlink(tmp_path.c_str());
            return true;
        }
        if (errno == EEXIST) {
            already_exists_out = true;
        }
    }
    return false;
}

class FileChunkWriteSession final : public IChunkWriteSession {
public:
    FileChunkWriteSession(std::filesystem::path tmp_path,
                          std::filesystem::path final_path,
                          std::filesystem::path shard_dir,
                          std::filesystem::path file_dir,
                          int tmp_fd,
                          const Sha256Digest& expected_sha256,
                          uint64_t expected_size)
        : tmp_path_(std::move(tmp_path)),
          final_path_(std::move(final_path)),
          shard_dir_(std::move(shard_dir)),
          file_dir_(std::move(file_dir)),
          tmp_fd_(tmp_fd),
          expected_sha256_(expected_sha256),
          expected_size_(expected_size),
          hasher_(dfg::crypto::HashAlgorithm::Sha256) {}

    ~FileChunkWriteSession() override {
        abort();
    }

    bool append(const void* data, std::size_t len) override {
        if (finished_ || tmp_fd_ < 0) {
            return false;
        }
        if (len == 0) {
            return true;
        }
        if (bytes_written_ + len > expected_size_) {
            failed_ = true;
            return false;
        }
        if (!write_all_fd(tmp_fd_, data, len)) {
            failed_ = true;
            return false;
        }
        hasher_.update(data, len);
        bytes_written_ += len;
        return true;
    }

    ChunkWriteOutcome commit() override {
        ChunkWriteOutcome outcome;
        if (finished_ || tmp_fd_ < 0) {
            outcome.status = ChunkWriteStatus::IoError;
            outcome.error_message = "write session already finished or invalid";
            return outcome;
        }
        if (failed_) {
            abort();
            outcome.status = ChunkWriteStatus::IoError;
            outcome.error_message = "write session encountered an error during append";
            return outcome;
        }
        if (bytes_written_ != expected_size_) {
            abort();
            outcome.status = ChunkWriteStatus::SizeMismatch;
            outcome.error_message = "received byte count does not match expected chunk size";
            return outcome;
        }

        const auto digest_vec = hasher_.finalize();
        if (digest_vec.size() != outcome.verified_sha256.size()) {
            abort();
            outcome.status = ChunkWriteStatus::IoError;
            outcome.error_message = "unexpected SHA-256 digest length";
            return outcome;
        }
        std::memcpy(outcome.verified_sha256.data(), digest_vec.data(), outcome.verified_sha256.size());

        if (outcome.verified_sha256 != expected_sha256_) {
            abort();
            outcome.status = ChunkWriteStatus::ChecksumMismatch;
            outcome.error_message = "chunk SHA-256 mismatch";
            return outcome;
        }

        // Durability barrier 1: flush temp file data before publication.
        if (::fdatasync(tmp_fd_) < 0) {
            const std::string err = std::strerror(errno);
            abort();
            outcome.status = ChunkWriteStatus::IoError;
            outcome.error_message = "fdatasync failed: " + err;
            return outcome;
        }
        ::close(tmp_fd_);
        tmp_fd_ = -1;

        std::error_code ec;
        const bool created_shard = !std::filesystem::exists(shard_dir_, ec);
        const bool created_file_dir = !std::filesystem::exists(file_dir_, ec);
        std::filesystem::create_directories(file_dir_, ec);
        if (ec) {
            ::unlink(tmp_path_.c_str());
            finished_ = true;
            outcome.status = ChunkWriteStatus::IoError;
            outcome.error_message = "failed to create chunk directory: " + ec.message();
            return outcome;
        }

        // Durability barrier 2: atomic no-replace publication under (file_hash, chunk_index).
        bool already_exists = false;
        if (!publish_no_replace(tmp_path_, final_path_, already_exists)) {
            ::unlink(tmp_path_.c_str());
            finished_ = true;

            if (already_exists) {
                Sha256Digest existing_digest{};
                uint64_t existing_size = 0;
                if (compute_file_sha256(final_path_, existing_digest, existing_size) &&
                    existing_size == expected_size_ &&
                    existing_digest == expected_sha256_) {
                    outcome.status = ChunkWriteStatus::AlreadyPresent;
                    outcome.verified_sha256 = existing_digest;
                    return outcome;
                }
                outcome.status = ChunkWriteStatus::Conflict;
                outcome.error_message = "existing published chunk conflicts with incoming metadata";
                return outcome;
            }

            outcome.status = ChunkWriteStatus::IoError;
            outcome.error_message = "atomic publish failed: " + std::string(std::strerror(errno));
            return outcome;
        }

        // Durability barrier 3: sync containing directory (and newly created namespace dirs).
        if (!fsync_directory(file_dir_) ||
            (created_file_dir && !fsync_directory(shard_dir_)) ||
            (created_shard && !fsync_directory(shard_dir_.parent_path()))) {
            finished_ = true;
            outcome.status = ChunkWriteStatus::IoError;
            outcome.error_message = "directory fsync failed after publish";
            return outcome;
        }

        finished_ = true;
        outcome.status = ChunkWriteStatus::Accepted;
        return outcome;
    }

    void abort() noexcept override {
        if (finished_) {
            return;
        }
        if (tmp_fd_ >= 0) {
            ::close(tmp_fd_);
            tmp_fd_ = -1;
        }
        if (!tmp_path_.empty()) {
            ::unlink(tmp_path_.c_str());
        }
        finished_ = true;
    }

private:
    std::filesystem::path tmp_path_;
    std::filesystem::path final_path_;
    std::filesystem::path shard_dir_;
    std::filesystem::path file_dir_;
    int tmp_fd_ = -1;
    Sha256Digest expected_sha256_{};
    uint64_t expected_size_ = 0;
    uint64_t bytes_written_ = 0;
    dfg::crypto::IncrementalHasher hasher_;
    bool failed_ = false;
    bool finished_ = false;
};

} // namespace

// --- ChunkReadHandle ---

ChunkReadHandle::~ChunkReadHandle() {
    close();
}

ChunkReadHandle::ChunkReadHandle(ChunkReadHandle&& other) noexcept
    : fd_(std::exchange(other.fd_, -1)),
      size_(std::exchange(other.size_, 0)) {}

ChunkReadHandle& ChunkReadHandle::operator=(ChunkReadHandle&& other) noexcept {
    if (this != &other) {
        close();
        fd_ = std::exchange(other.fd_, -1);
        size_ = std::exchange(other.size_, 0);
    }
    return *this;
}

void ChunkReadHandle::close() noexcept {
    if (fd_ >= 0) {
        ::close(fd_);
        fd_ = -1;
    }
    size_ = 0;
}

// --- FileChunkStore ---

FileChunkStore::FileChunkStore(std::filesystem::path base_dir)
    : base_dir_(std::move(base_dir)),
      tmp_dir_(base_dir_ / ".tmp") {
    std::filesystem::create_directories(base_dir_);
    std::filesystem::create_directories(tmp_dir_);
}

std::filesystem::path FileChunkStore::chunk_path(const Sha512Digest& file_hash,
                                                 uint64_t chunk_index) const {
    const std::string hex = dfg::crypto::digest_to_hex(file_hash);
    return base_dir_ / hex.substr(0, 2) / hex / (std::to_string(chunk_index) + ".chunk");
}

std::unique_ptr<IChunkWriteSession> FileChunkStore::begin_write(
    const Sha512Digest& file_hash,
    uint64_t chunk_index,
    const Sha256Digest& expected_sha256,
    uint64_t expected_size) {
    const std::string hex = dfg::crypto::digest_to_hex(file_hash);
    const std::filesystem::path shard_dir = base_dir_ / hex.substr(0, 2);
    const std::filesystem::path file_dir = shard_dir / hex;
    const std::filesystem::path final_path = file_dir / (std::to_string(chunk_index) + ".chunk");

    const uint64_t seq = g_temp_seq.fetch_add(1, std::memory_order_relaxed);
    const std::filesystem::path tmp_path =
        tmp_dir_ / (std::to_string(::getpid()) + "_" + std::to_string(seq) + ".tmp");

    const int tmp_fd = ::open(tmp_path.c_str(), O_WRONLY | O_CREAT | O_EXCL | O_CLOEXEC, 0640);
    if (tmp_fd < 0) {
        return nullptr;
    }

    return std::make_unique<FileChunkWriteSession>(
        tmp_path, final_path, shard_dir, file_dir, tmp_fd, expected_sha256, expected_size);
}

std::optional<ChunkReadHandle> FileChunkStore::open_read(
    const Sha512Digest& file_hash,
    uint64_t chunk_index) const {
    const std::filesystem::path path = chunk_path(file_hash, chunk_index);
    const int fd = ::open(path.c_str(), O_RDONLY | O_CLOEXEC);
    if (fd < 0) {
        return std::nullopt;
    }

    struct stat st{};
    if (::fstat(fd, &st) < 0 || !S_ISREG(st.st_mode)) {
        ::close(fd);
        return std::nullopt;
    }

    return ChunkReadHandle(fd, static_cast<uint64_t>(st.st_size));
}

bool FileChunkStore::exists(const Sha512Digest& file_hash, uint64_t chunk_index) const {
    std::error_code ec;
    return std::filesystem::is_regular_file(chunk_path(file_hash, chunk_index), ec);
}

bool FileChunkStore::remove(const Sha512Digest& file_hash, uint64_t chunk_index) {
    const std::filesystem::path path = chunk_path(file_hash, chunk_index);
    if (::unlink(path.c_str()) == 0) {
        (void)fsync_directory(path.parent_path());
        std::error_code ec;
        std::filesystem::remove(path.parent_path(), ec); // best-effort remove if empty
        return true;
    }
    return errno == ENOENT;
}

} // namespace dfg::storage
