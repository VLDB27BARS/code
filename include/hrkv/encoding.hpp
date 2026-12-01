#pragma once
#include "hrkv/config.hpp"
#include "hrkv/contracts.hpp"
#include <string>

namespace hrkv {
struct EncodingBlock {
    BlockCoordinate coordinate;
    ChunkRole role{ChunkRole::Data};
    Id128 chunk_id{};
    NodeId node_id{};
    std::optional<Digest> digest;
};
struct EncodingStripe {
    Id128 stripe_id{};
    std::uint64_t sequence{};
    bool committed{};
    Digest profile_digest{};
    std::vector<EncodingBlock> blocks;
    std::uint64_t attempts{};
    std::string last_error;
};
struct EncodingLoad { Status status{Status::BackendUnavailable}; std::vector<EncodingStripe> stripes; };
struct EncodingResult {
    Status status{Status::Ok};
    std::uint64_t attempted{}, committed{}, data_cache_refills{}, parity_writes{}, verified_blocks{}, elapsed_us{};
    std::optional<Id128> stripe_id;
    bool budget_exhausted{};
};
Id128 encoding_stripe_id(const Id128&, std::uint64_t sequence);
Id128 encoding_parity_id(const Id128&, const Id128&, BlockCoordinate);
std::string parity_item_key(const Id128&, const Id128&, BlockCoordinate);
}
