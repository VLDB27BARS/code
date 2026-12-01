#pragma once

#include <array>
#include <cstdint>
#include <optional>
#include <string>
#include <vector>

namespace hrkv {

using Bytes = std::vector<std::uint8_t>;
using Digest = std::array<std::uint8_t, 32>;
using Id128 = std::array<std::uint8_t, 16>;
using NodeId = std::uint32_t;
using Version = std::uint64_t;

// Table and key are opaque bytes. Their lengths participate in object hashing.
struct ObjectIdentity {
    Id128 dataset_id{};
    Bytes table;
    Bytes key;
};

// User-visible state is separate from immutable values retained for coding.
struct ObjectHead {
    ObjectIdentity identity;
    Digest physical_digest{};
    Version version{1};
    bool deleted{false};
    std::optional<Id128> request_id;
    std::string operation{"INSERT"};
};

enum class NodeRole { Active, Spare };
enum class CacheObservation { Pending, Present };

struct Location {
    NodeId home_node{};
    NodeId actual_node{};
    std::uint64_t ring_epoch{1};
    std::uint64_t location_epoch{1};
};

struct ChunkMembership {
    Id128 chunk_id{};
    Version chunk_generation{1};
    std::uint64_t offset_bytes{};
};

struct ObjectIndex {
    ObjectIdentity identity;
    Digest key_digest{};
    Version object_version{1};
    std::uint64_t value_length_bytes{};
    Digest value_digest{};
    bool deleted{false};
    Location location;
    CacheObservation cache_observation{CacheObservation::Pending};
    std::optional<ChunkMembership> membership;
};

enum class CodingLayout { FullProduct, HierarchicalDataOnly };

struct CodingParameters {
    std::uint32_t k1{4};
    std::uint32_t m1{2};
    std::uint32_t k2{2};
    std::uint32_t m2{1};
    std::uint64_t chunk_bytes{5120};
    // Omitted layout preserves existing datasets and aggregate initializers.
    CodingLayout layout{CodingLayout::FullProduct};

    std::uint32_t columns_in_row(std::uint32_t row) const {
        return layout == CodingLayout::HierarchicalDataOnly && row >= k2 ? k1 : k1 + m1;
    }

    std::uint64_t block_count() const {
        return std::uint64_t(k2) * (k1 + m1) + std::uint64_t(m2) * columns_in_row(k2);
    }
};

struct BlockCoordinate {
    std::uint32_t row{};
    std::uint32_t column{};
};

enum class ChunkRole { Data, RowParity, ColumnParity, CrossParity };
enum class ChunkState { Open, Sealed, Assigned };

struct ObjectExtent {
    Digest key_digest{};
    Version object_version{1};
    std::uint64_t offset_bytes{};
    std::uint64_t length_bytes{};
};

// Future encoding contract. Data chunks have members; parity chunks do not.
struct ChunkIndex {
    Id128 dataset_id{};
    Id128 chunk_id{};
    Version chunk_generation{1};
    ChunkRole role{ChunkRole::Data};
    ChunkState state{ChunkState::Open};
    std::uint64_t chunk_bytes{5120};
    std::uint64_t used_bytes{};
    Digest padded_chunk_digest{};
    Location location;
    std::vector<ObjectExtent> members;
    std::optional<Id128> stripe_id;
    std::optional<BlockCoordinate> coordinate;
};

struct GroupedChunk {
    ChunkIndex index;
    std::uint64_t node_sequence{};
    // Only OPEN chunks retain payload. SEALED payload is reconstructed on demand.
    Bytes open_value_bytes;
};

}  // namespace hrkv
