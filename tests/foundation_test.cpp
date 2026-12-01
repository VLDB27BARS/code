#include "hrkv/config.hpp"
#include "hrkv/hash.hpp"
#include "hrkv/hash_ring.hpp"

#include <algorithm>
#include <iostream>
#include <limits>
#include <stdexcept>
#include <tuple>

using namespace hrkv;

namespace {

void check(bool condition, const char* message) {
    if (!condition) throw std::runtime_error(message);
}

template <class F>
void rejects(F action) {
    try { action(); }
    catch (const std::invalid_argument&) { return; }
    throw std::runtime_error("invalid argument was accepted");
}

void same_tokens(const std::vector<RingToken>& a, const std::vector<RingToken>& b) {
    check(a.size() == b.size(), "token counts differ");
    for (std::size_t i = 0; i < a.size(); ++i) {
        check(std::tie(a[i].position, a[i].node_id, a[i].vnode_index)
           == std::tie(b[i].position, b[i].node_id, b[i].vnode_index), "tokens differ");
    }
}

}  // namespace

int main() {
    try {
        // SHA-256 published known-answer values, independent of ring code.
        check(hex_encode(sha256(std::string_view{})) ==
            "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855", "empty digest");
        check(hex_encode(sha256(std::string_view("abc"))) ==
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad", "abc digest");
        check(hex_encode(sha256(std::string_view(std::string(1000000, 'a')))) ==
            "cdc76e5c9914fb9281a1c7e284d73e67f1809a48a497200e046d39ccc7112cd0", "long digest");
        check(hex_decode("000d0aff") == Bytes({0, 13, 10, 255}), "binary hex decode");
        rejects([] { hex_decode("F0"); });
        rejects([] { hex_decode("0"); });
        rejects([] { hex_decode("gg"); });
        rejects([] { parse_id128("00"); });
        rejects([] { object_key_digest({}, {'a'}); });
        check(object_key_digest({'a', 'b'}, {'c'}) != object_key_digest({'a'}, {'b', 'c'}),
              "identity framing is ambiguous");

        Config config;
        config.dataset_id = parse_id128("aabbccddeeff00112233445566778899");
        config.ring = {"sha256-u64be-v1", 1, 20261010, 128};
        config.nodes = {{0, NodeRole::Active, "127.0.0.1", 12111},
                        {1, NodeRole::Active, "127.0.0.1", 12112},
                        {2, NodeRole::Active, "127.0.0.1", 12113}};
        const ConsistentHashRing ring(config.ring, config.nodes);
        check(ring.tokens().size() == 384, "default ring token count");
        const auto& tokens = ring.tokens();
        check(ring.owner_at(0) == tokens.front().node_id, "ring origin");
        check(ring.owner_at(std::numeric_limits<std::uint64_t>::max()) == tokens.front().node_id,
              "ring wraparound");
        for (std::size_t i = 0; i < tokens.size(); ++i) {
            if (i > 0 && tokens[i].position == tokens[i - 1].position) continue;
            check(ring.owner_at(tokens[i].position) == tokens[i].node_id, "inclusive token boundary");
            if (tokens[i].position > 0 && (i == 0 || tokens[i - 1].position < tokens[i].position - 1)) {
                check(ring.owner_at(tokens[i].position - 1) == tokens[i].node_id, "token predecessor");
            }
        }
        auto reversed = config.nodes;
        std::reverse(reversed.begin(), reversed.end());
        const ConsistentHashRing reordered(config.ring, reversed);
        same_tokens(tokens, reordered.tokens());
        check(ring.topology_json() == reordered.topology_json(), "canonical node order");
        check(ring.topology_digest() == reordered.topology_digest(), "canonical topology digest");

        auto with_spare = config.nodes;
        with_spare.push_back({18, NodeRole::Spare, "127.0.0.1", 11229});
        const ConsistentHashRing spare_ring(config.ring, with_spare);
        same_tokens(tokens, spare_ring.tokens());
        check(ring.topology_digest() != spare_ring.topology_digest(), "spare missing from topology");
        const ConsistentHashRing single(config.ring, {{42, NodeRole::Active, "127.0.0.1", 12000},
            {99, NodeRole::Spare, "127.0.0.1", 12001}});
        for (unsigned int i = 0; i < 256; ++i) {
            check(single.owner(object_key_digest({'t'}, {static_cast<std::uint8_t>(i)})) == 42,
                  "single-node route or spare exclusion");
        }
        rejects([&] { ConsistentHashRing bad(config.ring, {}); });
        rejects([&] { ConsistentHashRing bad(config.ring, {{1, NodeRole::Spare, "x", 1}}); });
        auto duplicate = config.nodes;
        duplicate.push_back(duplicate.front());
        rejects([&] { ConsistentHashRing bad(config.ring, duplicate); });
        auto bad_config = config.ring;
        bad_config.virtual_nodes_per_node = 0;
        rejects([&] { ConsistentHashRing bad(bad_config, config.nodes); });

        const auto key = object_item_key(config.dataset_id, Digest{}, UINT64_MAX);
        check(key.size() < 250 && key.find(' ') == std::string::npos, "internal key protocol limit");
        rejects([&] { object_item_key(config.dataset_id, Digest{}, 0); });
        std::cout << "PASS: SHA-256 answers, byte framing, ring boundaries, node order, spare exclusion, invalid inputs\n";
        return 0;
    } catch (const std::exception& error) {
        std::cerr << error.what() << '\n';
        return 1;
    }
}
