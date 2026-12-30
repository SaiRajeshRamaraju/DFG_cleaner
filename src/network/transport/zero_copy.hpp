#pragma once

#include <cstdint>
#include <sys/types.h>
#include <vector>

namespace dfg::net {

// Summary of a splice_to_replicas() transfer. replica_ok[i] is true only if
// dst_fds[i] received all bytes read from the source without failing.
struct SpliceFanoutResult {
    bool source_ok = false;
    uint64_t bytes_read = 0;
    std::vector<bool> replica_ok;
};

// Forwards total_len raw bytes from non-blocking src_fd to one or more
// non-blocking destination sockets using Linux pipe2() / splice() / tee().
// Per-step lack-of-progress timeout is progress_timeout_ms (< 0 waits
// forever). Invalid destination fds (< 0) or replica failures retire only that
// replica; source errors/timeouts clear source_ok and all replica_ok entries.
// May throw std::system_error if pipe creation fails.
SpliceFanoutResult splice_to_replicas(int src_fd,
                                      const std::vector<int>& dst_fds,
                                      uint64_t total_len,
                                      int progress_timeout_ms = 10000);

// Streams length bytes from a regular file descriptor file_fd starting at
// offset to non-blocking socket dst_fd via Linux sendfile().
// Returns false on invalid fd, EOF, error, or lack-of-progress timeout
// (progress_timeout_ms < 0 waits indefinitely).
bool sendfile_all(int dst_fd, int file_fd, off_t offset, uint64_t length,
                  int progress_timeout_ms = 10000);

} // namespace dfg::net
