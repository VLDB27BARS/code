#pragma once

#include "hrkv/model.hpp"

#include <string>
#include <string_view>

namespace hrkv {

Digest sha256(const Bytes& bytes);
Digest sha256(std::string_view bytes);
Digest object_key_digest(const Bytes& table, const Bytes& key);
// Physical versions are private identities. Their routing digest remains the
// original logical digest, so updates stay on the same assigned instance.
ObjectIdentity versioned_identity(const ObjectIdentity&, Version);
bool is_version_identity(const ObjectIdentity&);
Digest routing_digest(const ObjectIdentity&);
std::string hex_encode(const Bytes& bytes);
std::string hex_encode(const Digest& digest);
std::string hex_encode(const Id128& id);
Bytes hex_decode(std::string_view text);
Id128 parse_id128(std::string_view text);
std::string object_item_key(const Id128&, const Digest&, Version);

}  // namespace hrkv
