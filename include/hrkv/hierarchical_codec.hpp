#pragma once

#include "hrkv/contracts.hpp"

#include <string>

namespace hrkv {

inline constexpr const char* hierarchical_codec_profile_id = "hrkv-rs-gf8-full-v2";
inline constexpr const char* hrkv_jerasure_source_sha256 =
    "d62ecc384ea9c0f03193fb78d6265f6e96928673aef0d59de12ca515370f6350";
inline constexpr const char* hrkv_gf_complete_source_sha256 =
    "a4491182ac4618ba8ece9ae7e19ebc57a4602ea34d1b457370699a6e5e64e1ff";

inline const char* codec_profile_id(const CodingParameters& parameters) {
    return parameters.layout == CodingLayout::HierarchicalDataOnly
        ? "hrkv-rs-gf8-data-only-v2" : hierarchical_codec_profile_id;
}

struct CodecProfile {
    CodingParameters parameters;
    std::uint32_t word_bits{8};
    std::uint32_t primitive_polynomial{0x11d};
    // Full systematic generators, including identity rows, stored row-major.
    std::vector<std::uint8_t> row_generator;
    std::vector<std::uint8_t> column_generator;
    Digest digest{};
};

struct DecodePlan {
    Version stripe_generation{};
    RepairAxis axis{RepairAxis::Row};
    BlockCoordinate target;
    std::uint64_t offset_bytes{};
    std::uint64_t length_bytes{};
    // Coefficients correspond to helper order, not sorted block coordinates.
    std::vector<BlockCoordinate> helpers;
    std::vector<std::uint8_t> coefficients;
    Digest codec_profile_digest{};
};

// No database, cache or failed-block input. Native backend calls are serialized
// because the pinned Jerasure version has shared GF initialization/statistics.
class JerasureCodec final : public Codec {
public:
    CodecProfile profile(const CodingParameters&) const;
    DecodePlan plan_decode(const CodingParameters&, Version, RepairAxis,
        BlockCoordinate target, std::uint64_t offset_bytes,
        std::uint64_t length_bytes, const std::vector<BlockCoordinate>& helpers) const;
    std::vector<Bytes> encode(
        const CodingParameters&, const std::vector<Bytes>& data_chunks) override;
    Bytes decode_interval(const CodingParameters&, Version, RepairAxis,
        BlockCoordinate target, std::uint64_t offset_bytes,
        std::uint64_t length_bytes, const std::vector<HelperSlice>& helpers) override;
};

// Pure GF(256) primitive for future helper-chain accumulation. This computes
// sum(coefficients[i] * inputs[i]); it does not execute an ECPipe pipeline.
Bytes hrkv_weighted_sum(const std::vector<std::uint8_t>& coefficients,
                      const std::vector<Bytes>& inputs);
// Borrow inputs instead of constructing temporary owning copies per packet.
Bytes hrkv_weighted_sum_views(const std::vector<std::uint8_t>& coefficients,
                           const std::vector<const Bytes*>& inputs);
std::size_t hrkv_block_index(const CodingParameters&, BlockCoordinate);
ChunkRole hrkv_block_role(const CodingParameters&, BlockCoordinate);

}  // namespace hrkv
