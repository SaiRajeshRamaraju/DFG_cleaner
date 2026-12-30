#include "server/head_server/workers/upload_forwarder.hpp"

#include "network/rpc/rpc_codec.hpp"
#include "network/rpc/rpc_frame.hpp"
#include "network/transport/zero_copy.hpp"

#include <algorithm>
#include <vector>

namespace dfg::head_server {
namespace {

using namespace dfg::protocol;

constexpr std::size_t kDrainScratchSize = 65536;

// Reads and discards exactly total_len bytes within timeout_ms per recv.
// Returns false on EOF, error, or timeout.
bool drain_socket_bytes(dfg::net::TcpStream& stream, uint64_t total_len,
                        int timeout_ms) {
    uint8_t scratch[kDrainScratchSize];
    uint64_t remaining = total_len;
    while (remaining > 0) {
        const std::size_t want = static_cast<std::size_t>(
            std::min<uint64_t>(remaining, sizeof(scratch)));
        if (!stream.recv_exact(scratch, want, timeout_ms))
            return false;
        remaining -= want;
    }
    return true;
}

// Sends an ERROR_RESP frame; returns true if the frame was sent.
bool send_upload_error(dfg::net::TcpStream& stream, ErrorCode code,
                       const std::string& message, int timeout_ms) {
    return send_frame(stream, MsgType::ERROR_RESP,
                      encode(ErrorPayload{code, message}), timeout_ms);
}

// Asks target via REPAIR_CHUNK to pull and verify a chunk from source.
// Returns true only on a matching acceptance ACK; catches all exceptions.
bool try_repair_replica(const NodeEndpoint& target, const NodeEndpoint& source,
                        const Sha512Digest& file_hash, uint64_t chunk_index,
                        const Sha256Digest& expected_sha256,
                        uint64_t expected_size, int timeout_ms) {
    try {
        const int connect_timeout_ms =
            (timeout_ms > 0) ? std::min(timeout_ms, 5000) : 5000;
        dfg::net::TcpStream conn = dfg::net::TcpConnector::connect(
            target.host, target.port, connect_timeout_ms);
        RepairChunkRequest req{file_hash,     chunk_index, expected_sha256,
                               expected_size, source.host, source.port};
        if (!send_frame(conn, MsgType::REPAIR_CHUNK, encode(req), timeout_ms))
            return false;
        MessageHeader resp_hdr{};
        std::vector<uint8_t> resp_payload;
        if (!recv_frame(conn, resp_hdr, resp_payload, MAX_CONTROL_PAYLOAD_LEN,
                        timeout_ms))
            return false;
        const auto rtype = static_cast<MsgType>(resp_hdr.msg_type);
        if (rtype != MsgType::CHUNK_ACCEPTED &&
            rtype != MsgType::CHUNK_ALREADY_PRESENT)
            return false;
        ChunkAckPayload ack;
        return decode(resp_payload.data(), resp_payload.size(), ack) &&
               ack.file_hash == file_hash && ack.chunk_index == chunk_index &&
               ack.verified_sha256 == expected_sha256;
    } catch (const std::exception&) {
        return false;
    }
}

} // namespace

std::optional<dfg::net::TcpStream>
forward_chunk_upload(UploadTask task, dfg::metadata::IMetadataStore& metadata,
                     std::size_t replication_factor, int io_timeout_ms) {
    const auto& prefix = task.prefix;
    const auto& plan = task.plan;

    // Idempotent retry of an already-accepted chunk: drain bytes without
    // rewriting storage.
    if (plan.already_accepted) {
        if (!drain_socket_bytes(task.stream, prefix.chunk_size,
                                io_timeout_ms)) {
            return std::nullopt;
        }
        UploadAckResponse ack{
            prefix.file_hash, prefix.order_id,
            static_cast<uint32_t>(plan.accepted_replicas.size())};
        if (send_frame(task.stream, MsgType::UPLOAD_ACK, encode(ack),
                       io_timeout_ms)) {
            return std::move(task.stream);
        }
        return std::nullopt;
    }

    // Per-replica connection state tracked during fan-out and repair.
    struct ReplicaConn {
        NodeEndpoint node;
        dfg::net::TcpStream stream;
        bool verified = false;
        bool permanent_error = false;
    };

    const ChunkReplicationPrefix rep_prefix{
        prefix.file_hash, prefix.order_id, plan.expected_sha256,
        prefix.file_size, prefix.chunk_size};
    const auto rep_prefix_bytes = encode_prefix(rep_prefix);
    const auto rep_hdr_bytes = encode_header(
        make_header(MsgType::CHUNK_REPLICATION,
                    CHUNK_REPLICATION_PREFIX_SIZE + prefix.chunk_size));

    std::vector<ReplicaConn> replicas;
    std::vector<int> dst_fds;
    std::vector<std::size_t> dst_map;
    replicas.reserve(plan.target_replicas.size());
    dst_fds.reserve(plan.target_replicas.size());
    dst_map.reserve(plan.target_replicas.size());

    const int connect_timeout_ms =
        (io_timeout_ms > 0) ? std::min(io_timeout_ms, 5000) : 5000;
    for (std::size_t i = 0; i < plan.target_replicas.size(); ++i) {
        ReplicaConn rc;
        rc.node = plan.target_replicas[i];
        try {
            rc.stream = dfg::net::TcpConnector::connect(
                rc.node.host, rc.node.port, connect_timeout_ms);
            if (rc.stream.send_all(rep_hdr_bytes.data(), rep_hdr_bytes.size(),
                                   io_timeout_ms) &&
                rc.stream.send_all(rep_prefix_bytes.data(),
                                   rep_prefix_bytes.size(), io_timeout_ms)) {
                dst_fds.push_back(rc.stream.fd());
                dst_map.push_back(i);
            }
        } catch (const std::exception&) {
        }
        replicas.push_back(std::move(rc));
    }

    if (dst_fds.empty()) {
        send_upload_error(task.stream, ErrorCode::ReplicaFailure,
                          "failed to connect to any target chunk server", 2000);
        return std::nullopt;
    }

    const auto fanout = dfg::net::splice_to_replicas(
        task.stream.fd(), dst_fds, prefix.chunk_size, io_timeout_ms);
    if (!fanout.source_ok) {
        send_upload_error(task.stream, ErrorCode::SizeMismatch,
                          "client chunk stream interrupted or truncated", 2000);
        return std::nullopt;
    }

    std::vector<NodeEndpoint> verified_sources = plan.accepted_replicas;
    for (std::size_t j = 0; j < dst_map.size(); ++j) {
        if (!fanout.replica_ok[j])
            continue;
        auto& rc = replicas[dst_map[j]];
        MessageHeader ack_hdr{};
        std::vector<uint8_t> ack_payload;
        if (!recv_frame(rc.stream, ack_hdr, ack_payload,
                        MAX_CONTROL_PAYLOAD_LEN, io_timeout_ms))
            continue;
        const auto ack_type = static_cast<MsgType>(ack_hdr.msg_type);
        if (ack_type == MsgType::ERROR_RESP) {
            ErrorPayload err;
            if (decode(ack_payload.data(), ack_payload.size(), err) &&
                err.code == ErrorCode::StorageError) {
                rc.permanent_error = true;
            }
            continue;
        }
        if (ack_type != MsgType::CHUNK_ACCEPTED &&
            ack_type != MsgType::CHUNK_ALREADY_PRESENT)
            continue;
        ChunkAckPayload ack;
        if (!decode(ack_payload.data(), ack_payload.size(), ack) ||
            ack.file_hash != prefix.file_hash ||
            ack.chunk_index != prefix.order_id ||
            ack.verified_sha256 != plan.expected_sha256) {
            continue;
        }
        rc.verified = true;
        verified_sources.push_back(rc.node);
    }

    if (!verified_sources.empty()) {
        for (auto& rc : replicas) {
            if (rc.verified || rc.permanent_error)
                continue;
            for (const auto& source : verified_sources) {
                if (source.node_id == rc.node.node_id)
                    continue;
                if (try_repair_replica(rc.node, source, prefix.file_hash,
                                       prefix.order_id, plan.expected_sha256,
                                       plan.expected_size, io_timeout_ms)) {
                    rc.verified = true;
                    verified_sources.push_back(rc.node);
                    break;
                }
            }
        }
    }

    bool chunk_accepted = false;
    uint32_t accepted_count =
        static_cast<uint32_t>(plan.accepted_replicas.size());
    for (const auto& rc : replicas) {
        if (!rc.verified)
            continue;
        const auto rec_res = metadata.record_replica_accepted(
            prefix.file_hash, prefix.order_id, rc.node.node_id,
            replication_factor);
        if (rec_res.ok) {
            chunk_accepted = rec_res.chunk_accepted;
            accepted_count = rec_res.accepted_replica_count;
        }
    }

    if (!chunk_accepted) {
        send_upload_error(task.stream, ErrorCode::ReplicaFailure,
                          "failed to achieve required durable replica count",
                          io_timeout_ms);
        return std::move(task.stream);
    }

    UploadAckResponse ack{prefix.file_hash, prefix.order_id, accepted_count};
    if (send_frame(task.stream, MsgType::UPLOAD_ACK, encode(ack),
                   io_timeout_ms)) {
        return std::move(task.stream);
    }
    return std::nullopt;
}

} // namespace dfg::head_server
