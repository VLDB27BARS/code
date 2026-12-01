#pragma once
#include "hrkv/model.hpp"
#include <string>
#include <string_view>
namespace hrkv {
std::string base64_encode(const Bytes&);
// RFC 4648 standard alphabet, required padding, canonical unused bits.
Bytes base64_decode(std::string_view);
}
