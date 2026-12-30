#include "server/chunk_server/storage/chunk_store.hpp"
#include "server/chunk_server/storage/chunk_store_fs.hpp"

#include <atomic>
#include <cerrno>
#include <cstring>
#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>
#include <utility>

namespace dfg::storage {
namespace {

std::atomic<uint64_t> g_temp_seq{0};

// File-backed IChunkWriteSession coordinating fdatasync, atomic no-replace
// publish, directory fsync, and optional corruption quarantine on repair.
// repair_mutex and dir_mutex are non-owning refs owned by FileChunkStore.
class FileChunkWriteSession final : public IChunkWriteSession {
public:
    // Takes ownership of open tmp_fd; caller's mutexes must outlive session.
    FileChunkWriteSession(
        std::filesystem::path tmp_path, std::filesystem::path final_path,
        std::filesystem::path shard_dir, std::filesystem::path file_dir,
        std::filesystem::path quarantine_dir, std::string file_hash_hex,
        uint64_t chunk_index, int tmp_fd, const Sha256Digest& expected_sha256,
        uint64_t expected_size, bool quarantine_corrupt_on_conflict,
        std::mutex& repair_mutex, std::mutex& dir_mutex)
        : tmp_path_(std::move(tmp_path)), final_path_(std::move(final_path)),
          shard_dir_(std::move(shard_dir)), file_dir_(std::move(file_dir)),
          quarantine_dir_(std::move(quarantine_dir)),
          file_hash_hex_(std::move(file_hash_hex)), chunk_index_(chunk_index),
          tmp_fd_(tmp_fd), expected_sha256_(expected_sha256),
          expected_size_(expected_size),
          quarantine_corrupt_on_conflict_(quarantine_corrupt_on_conflict),
          repair_mutex_(repair_mutex), dir_mutex_(dir_mutex),
          hasher_(dfg::crypto::HashAlgorithm::Sha256) {}

    // Aborts the session if still unfinished to remove orphaned temp storage.
    ~FileChunkWriteSession() override { abort(); }

    // Writes len bytes to tmp_fd_ and updates the incremental SHA-256.
    // Returns false if finished, invalid, exceeding expected_size_, or on I/O.
    bool append(const void* data, std::size_t len) override {
        if (finished_ || tmp_fd_ < 0) {
            return false;
        }
        if (len == 0) {
            return true;
        }
        if (len > expected_size_ - bytes_written_) {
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

    // Validates size and SHA-256, fdatasyncs tmp_fd_, and publishes with up
    // to 16 retries across concurrent chunk removals.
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
            outcome.error_message =
                "write session encountered an error during append";
            return outcome;
        }
        if (bytes_written_ != expected_size_) {
            abort();
            outcome.status = ChunkWriteStatus::SizeMismatch;
            outcome.error_message =
                "received byte count does not match expected chunk size";
            return outcome;
        }

        const auto digest_vec = hasher_.finalize();
        if (digest_vec.size() != outcome.verified_sha256.size()) {
            abort();
            outcome.status = ChunkWriteStatus::IoError;
            outcome.error_message = "unexpected SHA-256 digest length";
            return outcome;
        }
        std::memcpy(outcome.verified_sha256.data(), digest_vec.data(),
                    outcome.verified_sha256.size());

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

        constexpr int kMaxPublishAttempts = 16;
        for (int attempt = 0; attempt < kMaxPublishAttempts; ++attempt) {
            PublishStatus pub = PublishStatus::IoError;
            {
                std::lock_guard<std::mutex> dir_lock(dir_mutex_);
                pub = try_publish_locked(outcome);
            }
            if (pub == PublishStatus::Published) {
                finished_ = true;
                outcome.status = ChunkWriteStatus::Accepted;
                return outcome;
            }
            if (pub == PublishStatus::IoError) {
                return outcome;
            }

            bool retry_publish = false;
            if (!resolve_existing_chunk(outcome, retry_publish)) {
                return outcome;
            }
            if (!retry_publish) {
                finished_ = true;
                outcome.status = ChunkWriteStatus::Accepted;
                return outcome;
            }
        }

        ::unlink(tmp_path_.c_str());
        finished_ = true;
        outcome.status = ChunkWriteStatus::IoError;
        outcome.error_message =
            "exceeded retry limit resolving concurrent chunk removal";
        return outcome;
    }

    // Closes tmp_fd_ and unlinks tmp_path_ once; no-op after finishing.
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
    // Outcome of a single atomic publish attempt under dir_mutex_.
    enum class PublishStatus {
        Published,
        AlreadyExists,
        IoError
    };

    // State observed when inspecting an already-present chunk at final_path_.
    enum class ExistingState {
        Matches,
        Conflict,
        Missing,
        IoError
    };

    // Creates parent dirs, publishes without overwriting, and fsyncs newly
    // created dirs. Caller must hold dir_mutex_. Unlinks tmp_path_ on error.
    PublishStatus try_publish_locked(ChunkWriteOutcome& outcome) {
        std::error_code ec;
        const bool shard_existed = std::filesystem::exists(shard_dir_, ec);
        if (ec) {
            ::unlink(tmp_path_.c_str());
            finished_ = true;
            outcome.status = ChunkWriteStatus::IoError;
            outcome.error_message =
                "failed to stat shard directory: " + ec.message();
            return PublishStatus::IoError;
        }
        const bool file_dir_existed = std::filesystem::exists(file_dir_, ec);
        if (ec) {
            ::unlink(tmp_path_.c_str());
            finished_ = true;
            outcome.status = ChunkWriteStatus::IoError;
            outcome.error_message =
                "failed to stat chunk directory: " + ec.message();
            return PublishStatus::IoError;
        }
        const bool created_shard = !shard_existed;
        const bool created_file_dir = !file_dir_existed;
        std::filesystem::create_directories(file_dir_, ec);
        if (ec) {
            ::unlink(tmp_path_.c_str());
            finished_ = true;
            outcome.status = ChunkWriteStatus::IoError;
            outcome.error_message =
                "failed to create chunk directory: " + ec.message();
            return PublishStatus::IoError;
        }

        // Durability barrier 2: atomic no-replace publication under
        // (file_hash, chunk_index).
        bool already_exists = false;
        int pub_errno = 0;
        if (!publish_no_replace(tmp_path_, final_path_, already_exists,
                                pub_errno)) {
            if (already_exists) {
                return PublishStatus::AlreadyExists;
            }
            ::unlink(tmp_path_.c_str());
            finished_ = true;
            outcome.status = ChunkWriteStatus::IoError;
            outcome.error_message = "atomic publish failed: " +
                                    std::string(std::strerror(pub_errno));
            return PublishStatus::IoError;
        }

        // Durability barrier 3: sync containing directory (and newly created
        // namespace dirs) before releasing dir_mutex_.
        if (!fsync_directory(file_dir_) ||
            (created_file_dir && !fsync_directory(shard_dir_)) ||
            (created_shard && !fsync_directory(shard_dir_.parent_path()))) {
            finished_ = true;
            outcome.status = ChunkWriteStatus::IoError;
            outcome.error_message = "directory fsync failed after publish";
            return PublishStatus::IoError;
        }
        return PublishStatus::Published;
    }

    // Computes final_path_'s SHA-256/size and compares to expected metadata.
    // Maps ENOENT to ExistingState::Missing.
    ExistingState inspect_existing_chunk(Sha256Digest& digest_out,
                                         int& errno_out) const noexcept {
        uint64_t existing_size = 0;
        if (!compute_file_sha256(final_path_, digest_out, existing_size,
                                 &errno_out)) {
            return (errno_out == ENOENT) ? ExistingState::Missing
                                         : ExistingState::IoError;
        }
        return (existing_size == expected_size_ &&
                digest_out == expected_sha256_)
                   ? ExistingState::Matches
                   : ExistingState::Conflict;
    }

    // Confirms the matching published chunk is still present and synced under
    // dir_mutex_. If remove() deleted it in the gap, immediately republishes
    // tmp_path_ while holding dir_mutex_ to avoid an ENOENT/Conflict race.
    bool confirm_existing_or_publish(const Sha256Digest& existing_digest,
                                     ChunkWriteOutcome& outcome,
                                     bool& retry_publish_out) {
        retry_publish_out = false;
        std::lock_guard<std::mutex> dir_lock(dir_mutex_);
        struct stat st{};
        if (::lstat(final_path_.c_str(), &st) == 0) {
            if (!fsync_directory(file_dir_)) {
                ::unlink(tmp_path_.c_str());
                finished_ = true;
                outcome.status = ChunkWriteStatus::IoError;
                outcome.error_message = "directory fsync failed";
                return false;
            }
            ::unlink(tmp_path_.c_str());
            finished_ = true;
            outcome.status = ChunkWriteStatus::AlreadyPresent;
            outcome.verified_sha256 = existing_digest;
            return false;
        }
        const int stat_err = errno;
        if (stat_err != ENOENT) {
            ::unlink(tmp_path_.c_str());
            finished_ = true;
            outcome.status = ChunkWriteStatus::IoError;
            outcome.error_message = "failed to stat existing chunk: " +
                                    std::string(std::strerror(stat_err));
            return false;
        }
        const PublishStatus pub = try_publish_locked(outcome);
        if (pub == PublishStatus::Published) {
            return true;
        }
        if (pub == PublishStatus::AlreadyExists) {
            retry_publish_out = true;
            return true;
        }
        return false;
    }

    // Resolves a conflict or match at final_path_. Returns true to finish
    // Accepted (retry_publish_out == false) or retry (retry_publish_out ==
    // true); returns false when outcome and finished_ are finalized.
    // Quarantines under repair_mutex_ only if quarantine_corrupt_on_conflict_
    // is set.
    bool resolve_existing_chunk(ChunkWriteOutcome& outcome,
                                bool& retry_publish_out) {
        retry_publish_out = false;
        Sha256Digest existing_digest{};
        int inspect_err = 0;
        const ExistingState state =
            inspect_existing_chunk(existing_digest, inspect_err);
        if (state == ExistingState::Matches) {
            return confirm_existing_or_publish(existing_digest, outcome,
                                               retry_publish_out);
        }
        if (state == ExistingState::Missing) {
            retry_publish_out = true;
            return true;
        }
        if (state == ExistingState::IoError) {
            ::unlink(tmp_path_.c_str());
            finished_ = true;
            outcome.status = ChunkWriteStatus::IoError;
            outcome.error_message = "failed to inspect existing chunk: " +
                                    std::string(std::strerror(inspect_err));
            return false;
        }

        if (!quarantine_corrupt_on_conflict_) {
            ::unlink(tmp_path_.c_str());
            finished_ = true;
            outcome.status = ChunkWriteStatus::Conflict;
            outcome.error_message =
                "existing published chunk conflicts with incoming metadata";
            return false;
        }

        // Serialize quarantine + recheck so concurrent repairs never quarantine
        // a valid copy.
        std::lock_guard<std::mutex> lock(repair_mutex_);
        const ExistingState locked_state =
            inspect_existing_chunk(existing_digest, inspect_err);
        if (locked_state == ExistingState::Matches) {
            return confirm_existing_or_publish(existing_digest, outcome,
                                               retry_publish_out);
        }
        if (locked_state == ExistingState::Missing) {
            retry_publish_out = true;
            return true;
        }
        if (locked_state == ExistingState::IoError) {
            ::unlink(tmp_path_.c_str());
            finished_ = true;
            outcome.status = ChunkWriteStatus::IoError;
            outcome.error_message = "failed to inspect existing chunk: " +
                                    std::string(std::strerror(inspect_err));
            return false;
        }

        std::lock_guard<std::mutex> dir_lock(dir_mutex_);
        std::filesystem::path quarantined_path;
        bool existed = false;
        std::string q_err;
        if (!quarantine_chunk_file(final_path_, quarantine_dir_, file_hash_hex_,
                                   chunk_index_, quarantined_path, existed,
                                   q_err)) {
            ::unlink(tmp_path_.c_str());
            finished_ = true;
            outcome.status = ChunkWriteStatus::IoError;
            outcome.error_message =
                "failed to quarantine corrupted chunk: " + q_err;
            return false;
        }

        const PublishStatus pub = try_publish_locked(outcome);
        if (pub == PublishStatus::Published) {
            return true;
        }
        if (pub == PublishStatus::AlreadyExists) {
            retry_publish_out = true;
            return true;
        }
        return false;
    }

    std::filesystem::path tmp_path_;
    std::filesystem::path final_path_;
    std::filesystem::path shard_dir_;
    std::filesystem::path file_dir_;
    std::filesystem::path quarantine_dir_;
    std::string file_hash_hex_;
    uint64_t chunk_index_ = 0;
    int tmp_fd_ = -1;
    Sha256Digest expected_sha256_{};
    uint64_t expected_size_ = 0;
    uint64_t bytes_written_ = 0;
    bool quarantine_corrupt_on_conflict_ = false;
    std::mutex& repair_mutex_;
    std::mutex& dir_mutex_;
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
    : fd_(std::exchange(other.fd_, -1)), size_(std::exchange(other.size_, 0)) {
}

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
    : base_dir_(std::move(base_dir)), tmp_dir_(base_dir_ / ".tmp"),
      quarantine_dir_(base_dir_ / ".quarantine") {
    std::filesystem::create_directories(base_dir_);
    std::filesystem::create_directories(tmp_dir_);
    std::filesystem::create_directories(quarantine_dir_);

    // Best-effort sweep of orphaned temporary files left behind by prior
    // crashes.
    std::error_code ec;
    for (const auto& entry :
         std::filesystem::directory_iterator(tmp_dir_, ec)) {
        if (entry.is_regular_file(ec) && entry.path().extension() == ".tmp") {
            std::filesystem::remove(entry.path(), ec);
        }
    }
}

std::filesystem::path FileChunkStore::chunk_path(const Sha512Digest& file_hash,
                                                 uint64_t chunk_index) const {
    const std::string hex = dfg::crypto::digest_to_hex(file_hash);
    return base_dir_ / hex.substr(0, 2) / hex /
           (std::to_string(chunk_index) + ".chunk");
}

std::unique_ptr<IChunkWriteSession>
FileChunkStore::begin_write(const Sha512Digest& file_hash, uint64_t chunk_index,
                            const Sha256Digest& expected_sha256,
                            uint64_t expected_size,
                            bool quarantine_corrupt_on_conflict) {
    const std::string hex = dfg::crypto::digest_to_hex(file_hash);
    const std::filesystem::path shard_dir = base_dir_ / hex.substr(0, 2);
    const std::filesystem::path file_dir = shard_dir / hex;
    const std::filesystem::path final_path =
        file_dir / (std::to_string(chunk_index) + ".chunk");

    const uint64_t seq = g_temp_seq.fetch_add(1, std::memory_order_relaxed);
    const std::filesystem::path tmp_path =
        tmp_dir_ /
        (std::to_string(::getpid()) + "_" + std::to_string(seq) + ".tmp");

    const int tmp_fd =
        ::open(tmp_path.c_str(), O_WRONLY | O_CREAT | O_EXCL | O_CLOEXEC, 0640);
    if (tmp_fd < 0) {
        return nullptr;
    }

    return std::make_unique<FileChunkWriteSession>(
        tmp_path, final_path, shard_dir, file_dir, quarantine_dir_, hex,
        chunk_index, tmp_fd, expected_sha256, expected_size,
        quarantine_corrupt_on_conflict, repair_mutex_, dir_mutex_);
}

std::optional<ChunkReadHandle>
FileChunkStore::open_read(const Sha512Digest& file_hash,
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

bool FileChunkStore::exists(const Sha512Digest& file_hash,
                            uint64_t chunk_index) const {
    std::error_code ec;
    return std::filesystem::is_regular_file(chunk_path(file_hash, chunk_index),
                                            ec);
}

bool FileChunkStore::remove(const Sha512Digest& file_hash,
                            uint64_t chunk_index) {
    const std::filesystem::path path = chunk_path(file_hash, chunk_index);
    std::lock_guard<std::mutex> dir_lock(dir_mutex_);
    if (::unlink(path.c_str()) == 0) {
        (void)fsync_directory(path.parent_path());
        std::error_code ec;
        std::filesystem::remove(path.parent_path(),
                                ec); // best-effort remove if empty
        return true;
    }
    return errno == ENOENT;
}

} // namespace dfg::storage
