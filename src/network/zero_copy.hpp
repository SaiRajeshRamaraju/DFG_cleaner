#pragma once

#include <cstdint>
#include <sys/types.h>
#include <vector>

namespace dfg::net {

struct SpliceFanoutResult {
    bool source_ok = false;
    uint64_t bytes_read = 0;
    std::vector<bool> replica_ok;
};

// Forwards total_len raw bytes from non-blocking src_fd to one or more
// non-blocking destination sockets using Linux pipe2() / splice() / tee().
SpliceFanoutResult splice_to_replicas(int src_fd,
                                      const std::vector<int>& dst_fds,
                                      uint64_t total_len,
                                      int progress_timeout_ms = 10000);

// Streams length bytes from a regular file descriptor file_fd starting at offset
// to non-blocking socket dst_fd via Linux sendfile().
bool sendfile_all(int dst_fd,
                  int file_fd,
                  off_t offset,
                  uint64_t length,
                  int progress_timeout_ms = 10000);

} // namespace dfg::net
