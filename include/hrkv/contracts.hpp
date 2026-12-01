#pragma once

#include "hrkv/model.hpp"

#include <chrono>
#include <optional>
#include <string>
#include <vector>

namespace hrkv {

using Deadline = std::chrono::steady_clock::time_point;

enum class Status {
    Ok,
    NotFound,
    AlreadyExists,
    IdempotencyConflict,
    InvalidArgument,
    BackendUnavailable,
    CommitUnknown,
    IntegrityError,
    ResourceExhausted,
    UnsupportedOperation
};

inline const char* status_name(Status status) {
    switch (status) {
    case Status::Ok: return "OK";
    case Status::NotFound: return "NOT_FOUND";
    case Status::AlreadyExists: return "ALREADY_EXISTS";
    case Status::IdempotencyConflict: return "IDEMPOTENCY_CONFLICT";
    case Status::InvalidArgument: return "INVALID_ARGUMENT";
    case Status::BackendUnavailable: return "BACKEND_UNAVAILABLE";
    case Status::CommitUnknown: return "COMMIT_UNKNOWN";
    case Status::IntegrityError: return "INTEGRITY_ERROR";
    case Status::ResourceExhausted: return "RESOURCE_EXHAUSTED";
    case Status::UnsupportedOperation: return "UNSUPPORTED_OPERATION";
    }
    return "UNKNOWN";
}

enum class ReadSource { None, Cache, Mysql, Degraded };
enum class RepairAxis { Row, Column, Both };

struct ReadItem {
    std::string internal_key;
    std::optional<Digest> object_digest;
    Digest expected_value_digest{};
    std::optional<Digest> actual_value_digest;
    std::uint64_t expected_value_bytes{};
    std::string outcome;
    std::uint64_t payload_received_bytes{}, socket_sent_bytes{}, socket_received_bytes{}, elapsed_us{};
};
struct HelperProbe {
    BlockCoordinate coordinate;
    NodeId node_id{};
    ChunkRole role{ChunkRole::Data};
    std::string outcome;
    std::vector<ReadItem> items;
};
struct SelectedHelper {
    BlockCoordinate coordinate;
    NodeId node_id{};
    ChunkRole role{ChunkRole::Data};
    std::uint8_t coefficient{};
};
struct AxisAttempt {
    RepairAxis axis{RepairAxis::Column};
    std::uint32_t required_helpers{};
    std::string outcome;
    std::vector<HelperProbe> probes;
    std::vector<SelectedHelper> selected;
    std::uint64_t elapsed_us{};
};
struct DegradedReadTrace {
    bool attempted{}, success{};
    std::string reason{"DISABLED"};
    std::optional<Id128> stripe_id;
    std::optional<BlockCoordinate> target;
    Digest codec_profile_digest{};
    std::uint64_t offset_bytes{}, length_bytes{};
    std::optional<RepairAxis> axis;
    std::vector<AxisAttempt> attempts;
    // All candidate GETs, including rejected/partial replies. Mathematical bytes
    // count only inputs selected for the final successful decode.
    std::uint64_t helper_gets{}, helper_payload_received_bytes{}, helper_socket_sent_bytes{}, helper_socket_received_bytes{};
    std::uint64_t mathematical_input_bytes{}, elapsed_us{}, decode_us{};
};

struct InsertRequest {
    Id128 request_id{};
    ObjectIdentity identity;
    Bytes value;
};

struct InsertResponse {
    Status status{Status::BackendUnavailable};
    std::optional<Version> object_version;
    std::optional<NodeId> node_id;
    bool durable{false};
    bool cache_written{false};
    bool encoded{false};
    bool replayed{false};
    std::optional<ChunkMembership> membership;
};

struct ReadRequest {
    Id128 request_id{};
    ObjectIdentity identity;
};

struct ReadResponse {
    Status status{Status::BackendUnavailable};
    ReadSource source{ReadSource::None};
    std::optional<Version> object_version;
    Bytes value;
    std::optional<NodeId> node_id;
    bool cache_refilled{false};
    std::optional<DegradedReadTrace> degraded_read;
};

class ObjectService {
public:
    virtual ~ObjectService() = default;
    virtual InsertResponse insert(const InsertRequest&, Deadline) = 0;
    virtual InsertResponse update(const InsertRequest&, Deadline) = 0;
    virtual InsertResponse erase(const ReadRequest&, Deadline) = 0;
    virtual ReadResponse read(const ReadRequest&, Deadline) = 0;
};

// Health is deliberately separate: failures must not change the ring's owner.
class HashRing {
public:
    virtual ~HashRing() = default;
    virtual NodeId owner(const Digest& key_digest) const = 0;
    virtual std::uint64_t epoch() const = 0;
    virtual Digest topology_digest() const = 0;
};

struct ObjectHeadsLoad {
    Status status{Status::BackendUnavailable};
    std::vector<ObjectHead> heads;
};

struct DirectoryLoad {
    Status status{Status::BackendUnavailable};
    std::vector<ObjectIndex> objects;
};

struct GroupingLoad {
    Status status{Status::BackendUnavailable};
    std::vector<GroupedChunk> chunks;
};

enum class CacheResult { Hit, Miss, Stored, Unavailable, Rejected, ProtocolError };

struct CacheRead {
    CacheResult result{CacheResult::Unavailable};
    Bytes value;
    std::uint64_t returned_value_bytes{};
};

class CacheStore {
public:
    virtual ~CacheStore() = default;
    virtual CacheRead get(
        NodeId, const std::string& internal_key, Deadline) = 0;
    virtual CacheResult set(
        NodeId, const std::string& internal_key, const Bytes&, Deadline) = 0;
};

// Shared byte codec used by encoding and P3 degraded reads. No failed bytes or
// SQL input is exposed by the decode signature.

struct HelperSlice {
    BlockCoordinate coordinate;
    Version stripe_generation{1};
    std::uint64_t offset_bytes{};
    Bytes value;
};

class Codec {
public:
    virtual ~Codec() = default;
    // Data-only row-major inputs -> full-grid row-major outputs.
    virtual std::vector<Bytes> encode(
        const CodingParameters&, const std::vector<Bytes>& data_chunks) = 0;
    virtual Bytes decode_interval(
        const CodingParameters&, Version stripe_generation, RepairAxis,
        BlockCoordinate target, std::uint64_t offset_bytes,
        std::uint64_t length_bytes, const std::vector<HelperSlice>& helpers) = 0;
};

}  // namespace hrkv
