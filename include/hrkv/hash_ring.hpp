#pragma once

#include "hrkv/config.hpp"
#include "hrkv/contracts.hpp"

#include <vector>

namespace hrkv {

struct RingToken {
    std::uint64_t position{};
    NodeId node_id{};
    std::uint32_t vnode_index{};
};

// Immutable snapshot: there is deliberately no health-dependent routing method.
class ConsistentHashRing final : public HashRing {
public:
    ConsistentHashRing(const RingConfig&, const std::vector<NodeConfig>&);
    NodeId owner(const Digest& key_digest) const override;
    std::uint64_t epoch() const override;
    Digest topology_digest() const override;
    std::uint64_t key_position(const Digest&) const;
    NodeId owner_at(std::uint64_t position) const;
    const std::vector<RingToken>& tokens() const;
    const std::string& topology_json() const;

private:
    RingConfig config_;
    std::vector<RingToken> tokens_;
    std::string topology_json_;
    Digest topology_digest_{};
};

}  // namespace hrkv
