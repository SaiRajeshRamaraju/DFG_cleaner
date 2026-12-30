#pragma once

#include "network/rpc/rpc_types.hpp"
#include "server/head_server/metadata/metadata_types.hpp"

#include <string>

namespace dfg::head_server {

// Performs ordered whole-file SHA-512 verification outside any metadata
// transaction across up to 2 attempts, rotating preferred replicas per
// attempt. Verifies chunk SHA-256, total size, and full SHA-512, then
// commits or marks failed under head_id.
void verify_uploaded_file(const dfg::protocol::Sha512Digest& file_hash,
                          const std::string& head_id,
                          dfg::metadata::IMetadataStore& metadata,
                          int io_timeout_ms);

} // namespace dfg::head_server
