#include "hrkv/hash_ring.hpp"
#include "hrkv/hash.hpp"

#include <algorithm>
#include <set>
#include <stdexcept>
#include <tuple>

namespace hrkv {
namespace {

void append_be(Bytes& bytes, std::uint64_t value, unsigned int width) {
    for (int shift = static_cast<int>(width * 8) - 8; shift >= 0; shift -= 8) {
        bytes.push_back(static_cast<std::uint8_t>(value >> shift));
    }
}

std::uint64_t prefix_u64(const Digest& digest) {
    std::uint64_t value = 0;
    for (std::size_t i = 0; i < 8; ++i) value = (value << 8) | digest[i];
    return value;
}

}  // namespace

ConsistentHashRing::ConsistentHashRing(const RingConfig& config, const std::vector<NodeConfig>& nodes)
    : config_(config) {
    if (config.algorithm != "sha256-u64be-v1" || config.epoch == 0
        || config.virtual_nodes_per_node == 0 || config.virtual_nodes_per_node > 65536) {
        throw std::invalid_argument("invalid hash ring configuration");
    }
    std::set<NodeId> ids;
    std::set<std::pair<std::string, std::uint16_t>> endpoints;
    std::uint64_t active = 0;
    for (const auto& node : nodes) {
        if (!ids.insert(node.id).second || node.host.empty() || node.memcached_port == 0
            || !endpoints.emplace(node.host, node.memcached_port).second
            || (node.role != NodeRole::Active && node.role != NodeRole::Spare)) {
            throw std::invalid_argument("invalid or duplicate ring node");
        }
        if (node.role == NodeRole::Active) ++active;
    }
    const auto count = active * config.virtual_nodes_per_node;
    if (active == 0 || nodes.size() > 4096 || count > 1048576) {
        throw std::invalid_argument("ring must have active nodes and at most 1048576 tokens");
    }
    tokens_.reserve(static_cast<std::size_t>(count));
    // sizeof()-1 drops the implicit terminator but retains the explicit NUL.
    constexpr char domain[] = "hrkv-ring-v1\0";
    for (const auto& node : nodes) {
        if (node.role != NodeRole::Active) continue;
        for (std::uint32_t j = 0; j < config.virtual_nodes_per_node; ++j) {
            Bytes bytes(domain, domain + sizeof(domain) - 1);
            append_be(bytes, config.seed, 8);
            append_be(bytes, node.id, 4);
            append_be(bytes, j, 4);
            tokens_.push_back({prefix_u64(sha256(bytes)), node.id, j});
        }
    }
    std::sort(tokens_.begin(), tokens_.end(), [](const auto& a, const auto& b) {
        return std::tie(a.position, a.node_id, a.vnode_index)
             < std::tie(b.position, b.node_id, b.vnode_index);
    });
    topology_json_ = canonical_topology_json(config, nodes);
    topology_digest_ = sha256(topology_json_);
}

std::uint64_t ConsistentHashRing::key_position(const Digest& key) const {
    constexpr char domain[] = "hrkv-key-v1\0";
    Bytes bytes(domain, domain + sizeof(domain) - 1);
    append_be(bytes, config_.seed, 8);
    bytes.insert(bytes.end(), key.begin(), key.end());
    return prefix_u64(sha256(bytes));
}

NodeId ConsistentHashRing::owner_at(std::uint64_t position) const {
    const auto it = std::lower_bound(tokens_.begin(), tokens_.end(), position,
        [](const RingToken& token, std::uint64_t needle) { return token.position < needle; });
    return (it == tokens_.end() ? tokens_.front() : *it).node_id;
}

NodeId ConsistentHashRing::owner(const Digest& key) const { return owner_at(key_position(key)); }
std::uint64_t ConsistentHashRing::epoch() const { return config_.epoch; }
Digest ConsistentHashRing::topology_digest() const { return topology_digest_; }
const std::vector<RingToken>& ConsistentHashRing::tokens() const { return tokens_; }
const std::string& ConsistentHashRing::topology_json() const { return topology_json_; }

}  // namespace hrkv
