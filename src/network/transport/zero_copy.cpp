#include "network/transport/zero_copy.hpp"
#include "network/transport/socket.hpp"

#include <algorithm>
#include <cerrno>
#include <chrono>
#include <fcntl.h>
#include <limits>
#include <poll.h>
#include <sys/sendfile.h>
#include <unistd.h>

namespace dfg::net {
namespace {

// Drains up to bytes from a pipe read fd to keep tee() offsets aligned.
void discard_pipe_bytes(int pipe_read_fd, std::size_t bytes) noexcept {
    char scratch[8192];
    while (bytes > 0) {
        const std::size_t to_read = std::min(bytes, sizeof(scratch));
        const ssize_t n = ::read(pipe_read_fd, scratch, to_read);
        if (n > 0) {
            bytes -= static_cast<std::size_t>(n);
        } else if (n < 0 && errno == EINTR) {
            continue;
        } else {
            break;
        }
    }
}

// Marks replica idx failed and discards its undelivered pipe bytes.
void retire_replica(std::size_t idx, SpliceFanoutResult& result,
                    std::vector<PipePair>& pipes,
                    std::vector<std::size_t>& pending) noexcept {
    result.replica_ok[idx] = false;
    discard_pipe_bytes(pipes[idx].read_fd(), pending[idx]);
    pending[idx] = 0;
}

// Splices pending bytes from each replica pipe into dst_fds, retiring
// replicas that error, hang up, or exceed progress_timeout_ms without
// progress. Always returns true once every pipe is drained or retired.
bool drain_replica_pipes(const std::vector<int>& dst_fds,
                         std::vector<PipePair>& pipes,
                         std::vector<std::size_t>& pending,
                         SpliceFanoutResult& result, int progress_timeout_ms) {
    using Clock = std::chrono::steady_clock;
    const std::size_t count = dst_fds.size();
    std::vector<Clock::time_point> last_progress(count, Clock::now());

    while (true) {
        std::vector<pollfd> pfds;
        std::vector<std::size_t> indices;
        pfds.reserve(count);
        indices.reserve(count);

        for (std::size_t i = 0; i < count; ++i) {
            while (result.replica_ok[i] && pending[i] > 0) {
                const ssize_t out =
                    ::splice(pipes[i].read_fd(), nullptr, dst_fds[i], nullptr,
                             pending[i], SPLICE_F_MOVE | SPLICE_F_NONBLOCK);
                if (out > 0) {
                    pending[i] -= static_cast<std::size_t>(out);
                    last_progress[i] = Clock::now();
                    continue;
                }
                if (out < 0 && errno == EINTR)
                    continue;
                if (out < 0 && (errno == EAGAIN || errno == EWOULDBLOCK))
                    break;
                retire_replica(i, result, pipes, pending);
                break;
            }
            if (result.replica_ok[i] && pending[i] > 0) {
                pollfd p{};
                p.fd = dst_fds[i];
                p.events = POLLOUT;
                pfds.push_back(p);
                indices.push_back(i);
            }
        }

        if (pfds.empty())
            return true;

        int min_wait_ms = progress_timeout_ms;
        const auto now = Clock::now();
        bool any_pending = false;
        if (progress_timeout_ms > 0) {
            for (std::size_t idx : indices) {
                const auto elapsed =
                    std::chrono::duration_cast<std::chrono::milliseconds>(
                        now - last_progress[idx]);
                const int64_t bounded_elapsed =
                    std::min<int64_t>(elapsed.count(), progress_timeout_ms);
                const int rem =
                    progress_timeout_ms - static_cast<int>(bounded_elapsed);
                if (rem <= 0) {
                    retire_replica(idx, result, pipes, pending);
                } else {
                    min_wait_ms = std::min(min_wait_ms, rem);
                    any_pending = true;
                }
            }
        } else {
            min_wait_ms = (progress_timeout_ms < 0) ? -1 : 0;
            any_pending = true;
        }
        if (!any_pending)
            return true;

        const int prc = ::poll(pfds.data(), pfds.size(), min_wait_ms);
        if (prc < 0 && errno == EINTR)
            continue;
        if (prc < 0) {
            for (std::size_t idx : indices) {
                if (pending[idx] > 0)
                    retire_replica(idx, result, pipes, pending);
            }
            return true;
        }
        if (prc == 0 && progress_timeout_ms >= 0) {
            const auto check_now = Clock::now();
            for (std::size_t idx : indices) {
                if (!result.replica_ok[idx] || pending[idx] == 0)
                    continue;
                const auto elapsed =
                    std::chrono::duration_cast<std::chrono::milliseconds>(
                        check_now - last_progress[idx]);
                if (elapsed.count() >= progress_timeout_ms)
                    retire_replica(idx, result, pipes, pending);
            }
        } else {
            for (std::size_t j = 0; j < pfds.size(); ++j) {
                const std::size_t idx = indices[j];
                if ((pfds[j].revents & (POLLERR | POLLHUP | POLLNVAL)) != 0 &&
                    result.replica_ok[idx] && pending[idx] > 0) {
                    retire_replica(idx, result, pipes, pending);
                }
            }
        }
    }
}

} // namespace

SpliceFanoutResult splice_to_replicas(int src_fd,
                                      const std::vector<int>& dst_fds,
                                      uint64_t total_len,
                                      int progress_timeout_ms) {
    SpliceFanoutResult result;
    result.replica_ok.assign(dst_fds.size(), true);

    if (dst_fds.empty()) {
        result.source_ok = (total_len == 0);
        return result;
    }
    if (total_len == 0) {
        result.source_ok = true;
        return result;
    }

    const std::size_t count = dst_fds.size();
    for (std::size_t i = 0; i < count; ++i) {
        if (dst_fds[i] < 0)
            result.replica_ok[i] = false;
    }

    std::vector<PipePair> pipes(count);
    std::size_t min_cap = std::numeric_limits<std::size_t>::max();
    for (std::size_t i = 0; i < count; ++i) {
        if (i + 1 == count || result.replica_ok[i]) {
            pipes[i] = PipePair::create(true, true);
            min_cap = std::min(min_cap, pipes[i].capacity());
        }
    }
    const std::size_t batch_cap = std::min<std::size_t>(min_cap, 65536);

    PipePair& in_pipe = pipes[count - 1];
    uint64_t remaining = total_len;
    result.source_ok = true;

    while (remaining > 0) {
        const std::size_t want =
            static_cast<std::size_t>(std::min<uint64_t>(remaining, batch_cap));
        ssize_t in_bytes = -1;
        while (true) {
            in_bytes = ::splice(src_fd, nullptr, in_pipe.write_fd(), nullptr,
                                want, SPLICE_F_MOVE | SPLICE_F_NONBLOCK);
            if (in_bytes > 0)
                break;
            if (in_bytes == 0) {
                result.source_ok = false;
                break;
            }
            if (errno == EINTR)
                continue;
            if (errno == EAGAIN || errno == EWOULDBLOCK) {
                if (!detail::wait_single_fd(src_fd, POLLIN,
                                            progress_timeout_ms)) {
                    result.source_ok = false;
                    break;
                }
                continue;
            }
            result.source_ok = false;
            break;
        }

        if (!result.source_ok) {
            result.replica_ok.assign(result.replica_ok.size(), false);
            return result;
        }

        std::size_t rem = static_cast<std::size_t>(in_bytes);
        remaining -= rem;
        result.bytes_read += rem;

        // Track how many leading bytes of in_pipe have already been teed into
        // each replica's pipe so partial tee() returns never duplicate bytes or
        // spuriously drop healthy replicas.
        std::vector<std::size_t> have(count, 0);
        while (rem > 0) {
            std::vector<std::size_t> pending(count, 0);
            std::size_t step = rem;

            for (std::size_t i = 0; i + 1 < count; ++i) {
                if (!result.replica_ok[i])
                    continue;
                if (have[i] == 0) {
                    ssize_t teed = -1;
                    do {
                        teed = ::tee(in_pipe.read_fd(), pipes[i].write_fd(),
                                     rem, SPLICE_F_NONBLOCK);
                    } while (teed < 0 && errno == EINTR);
                    if (teed > 0) {
                        have[i] = static_cast<std::size_t>(teed);
                        pending[i] = have[i];
                    } else {
                        result.replica_ok[i] = false;
                        continue;
                    }
                }
                step = std::min(step, have[i]);
            }

            if (result.replica_ok[count - 1]) {
                pending[count - 1] = step;
            } else {
                discard_pipe_bytes(in_pipe.read_fd(), step);
            }

            drain_replica_pipes(dst_fds, pipes, pending, result,
                                progress_timeout_ms);

            rem -= step;
            for (std::size_t i = 0; i + 1 < count; ++i) {
                if (result.replica_ok[i])
                    have[i] -= step;
            }
        }
    }

    return result;
}

bool sendfile_all(int dst_fd, int file_fd, off_t offset, uint64_t length,
                  int progress_timeout_ms) {
    if (length == 0)
        return true;
    if (dst_fd < 0 || file_fd < 0)
        return false;

    uint64_t remaining = length;
    off_t current_offset = offset;
    while (remaining > 0) {
        const std::size_t to_send = static_cast<std::size_t>(
            std::min<uint64_t>(remaining, 1024ULL * 1024ULL));
        const ssize_t sent =
            ::sendfile(dst_fd, file_fd, &current_offset, to_send);
        if (sent > 0) {
            remaining -= static_cast<uint64_t>(sent);
            continue;
        }
        if (sent == 0)
            return false;
        if (errno == EINTR)
            continue;
        if (errno == EAGAIN || errno == EWOULDBLOCK) {
            short revents = 0;
            if (!detail::wait_single_fd(dst_fd, POLLOUT, progress_timeout_ms,
                                        &revents))
                return false;
            if ((revents & POLLERR) != 0)
                return false;
            continue;
        }
        return false;
    }
    return true;
}

} // namespace dfg::net
