#include "hrkv/hash.hpp"

#include <openssl/evp.h>

#include <algorithm>
#include <limits>
#include <stdexcept>

namespace hrkv {
namespace {

Digest digest_bytes(const void* data, std::size_t length) {
    Digest result{};
    unsigned int written = 0;
    if (EVP_Digest(data, length, result.data(), &written, EVP_sha256(), nullptr) != 1
        || written != result.size()) {
        throw std::runtime_error("SHA-256 calculation failed");
    }
    return result;
}

void append_u32(Bytes& bytes, std::uint32_t value) {
    for (int shift = 24; shift >= 0; shift -= 8) {
        bytes.push_back(static_cast<std::uint8_t>(value >> shift));
    }
}

template <class Container>
std::string encode(const Container& bytes) {
    constexpr char digits[] = "0123456789abcdef";
    std::string result;
    result.reserve(bytes.size() * 2);
    for (auto byte : bytes) {
        result.push_back(digits[byte >> 4]);
        result.push_back(digits[byte & 15]);
    }
    return result;
}

int nibble(char c) {
    if (c >= '0' && c <= '9') return c - '0';
    if (c >= 'a' && c <= 'f') return c - 'a' + 10;
    throw std::invalid_argument("hex must contain only lowercase hexadecimal digits");
}

const Bytes& version_table() {
    static const char marker[] = "\0hrkv:versions:v1";
    static const Bytes table(marker, marker + sizeof(marker) - 1);
    return table;
}

Version physical_version(const ObjectIdentity& identity) {
    if (identity.key.size() != 40) throw std::invalid_argument("invalid version identity");
    Version version = 0;
    for (std::size_t i = 32; i < 40; ++i) version = (version << 8) | identity.key[i];
    if (version < 2) throw std::invalid_argument("invalid physical version");
    return version;
}

}  // namespace

Digest sha256(const Bytes& bytes) { return digest_bytes(bytes.data(), bytes.size()); }
Digest sha256(std::string_view bytes) { return digest_bytes(bytes.data(), bytes.size()); }

Digest object_key_digest(const Bytes& table, const Bytes& key) {
    if (table.empty() || key.empty()
        || table.size() > std::numeric_limits<std::uint32_t>::max()
        || key.size() > std::numeric_limits<std::uint32_t>::max()) {
        throw std::invalid_argument("table and key must be nonempty and fit u32 lengths");
    }
    Bytes identity;
    identity.reserve(8 + table.size() + key.size());
    append_u32(identity, static_cast<std::uint32_t>(table.size()));
    identity.insert(identity.end(), table.begin(), table.end());
    append_u32(identity, static_cast<std::uint32_t>(key.size()));
    identity.insert(identity.end(), key.begin(), key.end());
    return sha256(identity);
}

bool is_version_identity(const ObjectIdentity& identity) {
    return identity.table == version_table();
}

ObjectIdentity versioned_identity(const ObjectIdentity& logical, Version version) {
    if (!version || is_version_identity(logical))
        throw std::invalid_argument("invalid logical object identity or version");
    if (version == 1) return logical;
    const auto digest = object_key_digest(logical.table, logical.key);
    ObjectIdentity physical{logical.dataset_id, version_table(), Bytes(digest.begin(), digest.end())};
    for (int shift = 56; shift >= 0; shift -= 8)
        physical.key.push_back(static_cast<std::uint8_t>(version >> shift));
    return physical;
}

Digest routing_digest(const ObjectIdentity& identity) {
    if (!is_version_identity(identity)) return object_key_digest(identity.table, identity.key);
    (void)physical_version(identity);
    Digest digest{};
    std::copy_n(identity.key.begin(), digest.size(), digest.begin());
    return digest;
}

std::string hex_encode(const Bytes& bytes) { return encode(bytes); }
std::string hex_encode(const Digest& bytes) { return encode(bytes); }
std::string hex_encode(const Id128& bytes) { return encode(bytes); }

Bytes hex_decode(std::string_view text) {
    if (text.size() % 2 != 0) throw std::invalid_argument("hex must have an even length");
    Bytes bytes;
    bytes.reserve(text.size() / 2);
    for (std::size_t i = 0; i < text.size(); i += 2) {
        bytes.push_back(static_cast<std::uint8_t>((nibble(text[i]) << 4) | nibble(text[i + 1])));
    }
    return bytes;
}

Id128 parse_id128(std::string_view text) {
    if (text.size() != 32) throw std::invalid_argument("identifier must be hex32");
    auto bytes = hex_decode(text);
    Id128 result{};
    std::copy(bytes.begin(), bytes.end(), result.begin());
    return result;
}

std::string object_item_key(const Id128& dataset, const Digest& key, Version version) {
    if (version == 0) throw std::invalid_argument("object version must be positive");
    return "hrkv1:o:" + hex_encode(dataset) + ":" + hex_encode(key) + ":v" + std::to_string(version);
}

}  // namespace hrkv
