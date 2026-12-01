#pragma once
#include "hrkv/encoding.hpp"

namespace hrkv {
// Restore immutable data to its original instance without changing the layout.
struct RepairRequest {
    Id128 request_id{};
    Id128 stripe_id{};
    BlockCoordinate target;
    RepairAxis axis{RepairAxis::Column};
    std::optional<NodeId> decoder_node;
    std::optional<Digest> execution_digest;
    // PIPELINE binds the first helper as execution entry, not a centralized decoder.
    bool pipeline{};
    bool direct_target{};
    // Two disjoint ECPipe chains share one target.
    bool dual_pipeline{};
};
} // namespace hrkv
