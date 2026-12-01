#include "hrkv/hash.hpp"
#include "hrkv/hash_ring.hpp"

#include <iostream>
#include <limits>
#include <stdexcept>

using namespace hrkv;

namespace {
void check(bool value, const char* message) {
    if (!value) throw std::runtime_error(message);
}
template<class F> void rejects(F operation) {
    try { operation(); }
    catch (const std::invalid_argument&) { return; }
    throw std::runtime_error("invalid version identity accepted");
}
}

int main() {
    try {
        const auto dataset = parse_id128("1234567890abcdef1234567890abcdef");
        const ObjectIdentity logical{dataset, {'t', 0, 'x'}, {'k', 255, 0}};
        const auto first = versioned_identity(logical, 1);
        check(first.table == logical.table && first.key == logical.key, "version one changed existing keys");
        const auto digest = object_key_digest(logical.table, logical.key);
        const auto second = versioned_identity(logical, 2);
        const auto third = versioned_identity(logical, 3);
        check(is_version_identity(second), "version namespace is not reserved");
        check(second.dataset_id == dataset && second.key.size() == 40, "invalid physical identity shape");
        check(routing_digest(second) == digest && routing_digest(third) == digest, "updates changed instance routing");
        check(object_key_digest(second.table, second.key) != digest, "update overwrote original physical record");
        check(object_key_digest(second.table, second.key) != object_key_digest(third.table, third.key), "versions reuse storage keys");
        auto other = logical;
        other.key.push_back(1);
        const auto other_version = versioned_identity(other, 2);
        check(other_version.key != second.key, "two logical keys share a version identity");
        const auto maximum = versioned_identity(logical, std::numeric_limits<Version>::max());
        check(routing_digest(maximum) == digest, "64-bit version was truncated");
        rejects([&] { versioned_identity(logical, 0); });
        rejects([&] { versioned_identity(second, 3); });
        auto malformed = second;
        malformed.key.pop_back();
        rejects([&] { routing_digest(malformed); });
        malformed = second;
        for (std::size_t i = 32; i < malformed.key.size(); ++i) malformed.key[i] = 0;
        rejects([&] { routing_digest(malformed); });
        std::cout << "version identity and stable routing: PASS\n";
        return 0;
    } catch (const std::exception& error) {
        std::cerr << error.what() << '\n';
        return 1;
    }
}
