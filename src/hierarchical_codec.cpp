#include "hrkv/hierarchical_codec.hpp"
#include "hrkv/hash.hpp"
#include "hrkv/limits.hpp"

extern "C" {
#include <galois.h>
#include <jerasure.h>
#include <reed_sol.h>
}

#include <algorithm>
#include <cstdlib>
#include <memory>
#include <map>
#include <mutex>
#include <stdexcept>
#include <tuple>

namespace hrkv {
namespace {

constexpr std::uint64_t max_grid_blocks = 4096;
std::mutex native_mutex;

void validate(const CodingParameters& p) {
    const auto valid_line = [](std::uint32_t k, std::uint32_t m) {
        return k >= 1 && k <= 255 && m >= 1 && m <= 255
            && std::uint64_t(k) + m <= 256;
    };
    if ((p.layout != CodingLayout::FullProduct && p.layout != CodingLayout::HierarchicalDataOnly)
        || !valid_line(p.k1, p.m1) || !valid_line(p.k2, p.m2)
        || p.chunk_bytes == 0 || p.chunk_bytes > max_chunk_bytes
        || p.block_count() > max_grid_blocks
        || p.block_count() * p.chunk_bytes > max_codec_grid_bytes) {
        throw std::invalid_argument("unsupported hierarchical dimensions/capacity (GF8, blocks 1..10 MiB, grid at most 4096 blocks/1 GiB)");
    }
}

void interval(const CodingParameters& p, Version generation,
              std::uint64_t offset, std::uint64_t length) {
    if (generation == 0 || length == 0 || offset > p.chunk_bytes
        || length > p.chunk_bytes - offset) {
        throw std::invalid_argument("invalid stripe generation or repair interval");
    }
}

// Must be called while holding native_mutex.
void check_field() {
    if (galois_init_default_field(8) != 0)
        throw std::runtime_error("cannot initialize GF(256)");
    if (galois_single_multiply(128, 2, 8) != 0x1d)
        throw std::runtime_error("native GF polynomial differs from codec profile");
}

std::vector<std::uint8_t> generator(std::uint32_t k, std::uint32_t m) {
    std::lock_guard<std::mutex> lock(native_mutex);
    check_field();
    std::unique_ptr<int, decltype(&std::free)> parity(
        reed_sol_vandermonde_coding_matrix(static_cast<int>(k), static_cast<int>(m), 8),
        &std::free);
    if (!parity) throw std::runtime_error("cannot construct RS generator");
    std::vector<std::uint8_t> result((k + m) * k, 0);
    for (std::uint32_t i = 0; i < k; ++i) result[i * k + i] = 1;
    for (std::uint32_t i = 0; i < k * m; ++i) {
        if (parity.get()[i] < 0 || parity.get()[i] > 255)
            throw std::runtime_error("native generator is outside GF8");
        result[k * k + i] = static_cast<std::uint8_t>(parity.get()[i]);
    }
    return result;
}

void u32(Bytes& bytes, std::uint32_t v) {
    for (int shift = 24; shift >= 0; shift -= 8)
        bytes.push_back(static_cast<std::uint8_t>(v >> shift));
}
void u64(Bytes& bytes, std::uint64_t v) {
    for (int shift = 56; shift >= 0; shift -= 8)
        bytes.push_back(static_cast<std::uint8_t>(v >> shift));
}

Digest profile_digest(const CodecProfile& profile) {
    constexpr char domain[] = "hrkv1:coding-profile\0";
    Bytes bytes(domain, domain + sizeof(domain) - 1);
    const std::string id(codec_profile_id(profile.parameters));
    u32(bytes, static_cast<std::uint32_t>(id.size()));
    bytes.insert(bytes.end(), id.begin(), id.end());
    u32(bytes, profile.word_bits);
    u32(bytes, profile.primitive_polynomial);
    const auto& p = profile.parameters;
    u32(bytes, p.k1); u32(bytes, p.m1); u32(bytes, p.k2); u32(bytes, p.m2);
    u64(bytes, p.chunk_bytes);
    for (const char* hash : {hrkv_jerasure_source_sha256, hrkv_gf_complete_source_sha256}) {
        const auto raw = hex_decode(hash);
        bytes.insert(bytes.end(), raw.begin(), raw.end());
    }
    for (const auto* matrix : {&profile.row_generator, &profile.column_generator}) {
        u32(bytes, static_cast<std::uint32_t>(matrix->size()));
        bytes.insert(bytes.end(), matrix->begin(), matrix->end());
    }
    return sha256(bytes);
}

// GF-Complete kernels may require aligned, word-sized private scratch regions.
// Padding these regions never changes the logical block/value length or digest.
struct AlignedRegion {
    explicit AlignedRegion(std::size_t logical_size) {
        size = (logical_size + 63) / 64 * 64;
        void* allocation = nullptr;
        if (posix_memalign(&allocation, 64, size) != 0) throw std::bad_alloc();
        memory.reset(static_cast<char*>(allocation));
        std::fill_n(memory.get(), size, 0);
    }
    std::size_t size{};
    std::unique_ptr<char, decltype(&std::free)> memory{nullptr, &std::free};
};

}  // namespace

std::size_t hrkv_block_index(const CodingParameters& p, BlockCoordinate c) {
    validate(p);
    if (c.row >= p.k2 + p.m2 || c.column >= p.columns_in_row(c.row))
        throw std::invalid_argument("block coordinate is outside the configured coding layout");
    if (c.row < p.k2)
        return std::size_t(c.row) * (p.k1 + p.m1) + c.column;
    return std::size_t(p.k2) * (p.k1 + p.m1)
        + std::size_t(c.row - p.k2) * p.columns_in_row(c.row) + c.column;
}

ChunkRole hrkv_block_role(const CodingParameters& p, BlockCoordinate c) {
    hrkv_block_index(p, c);
    if (c.row < p.k2)
        return c.column < p.k1 ? ChunkRole::Data : ChunkRole::RowParity;
    return c.column < p.k1 ? ChunkRole::ColumnParity : ChunkRole::CrossParity;
}

CodecProfile JerasureCodec::profile(const CodingParameters& p) const {
    validate(p);
    // Parameters and pinned sources fully determine this immutable profile.
    // Reuse it across storage descriptors and requests; matrix construction is
    // configuration work, not part of every block/packet repair.
    using Key=std::tuple<std::uint32_t,std::uint32_t,std::uint32_t,std::uint32_t,std::uint64_t,CodingLayout>;
    static std::mutex cache_mutex;
    static std::map<Key,CodecProfile> cache;
    const Key key{p.k1,p.m1,p.k2,p.m2,p.chunk_bytes,p.layout};
    {
        std::lock_guard<std::mutex> lock(cache_mutex);
        const auto found=cache.find(key);
        if(found!=cache.end()) return found->second;
    }
    CodecProfile result;
    result.parameters = p;
    result.row_generator = generator(p.k1, p.m1);
    result.column_generator = generator(p.k2, p.m2);
    result.digest = profile_digest(result);
    {
        std::lock_guard<std::mutex> lock(cache_mutex);
        if(cache.size()>=32) cache.erase(cache.begin());
        cache.emplace(key,result);
    }
    return result;
}

DecodePlan JerasureCodec::plan_decode(const CodingParameters& p, Version generation,
    RepairAxis axis, BlockCoordinate target, std::uint64_t offset, std::uint64_t length,
    const std::vector<BlockCoordinate>& helpers) const {
    validate(p);
    interval(p, generation, offset, length);
    hrkv_block_index(p, target);
    if (axis != RepairAxis::Row && axis != RepairAxis::Column)
        throw std::invalid_argument("invalid repair axis");
    const bool row = axis == RepairAxis::Row;
    if (p.layout == CodingLayout::HierarchicalDataOnly
        && ((row && target.row >= p.k2) || (!row && target.column >= p.k1)))
        throw std::invalid_argument("the selected parity block has no protection on this axis");
    const auto k = row ? p.k1 : p.k2;
    if (helpers.size() != k)
        throw std::invalid_argument("repair requires exactly k distinct helpers on the selected line");
    std::vector<std::uint32_t> positions;
    for (auto helper : helpers) {
        hrkv_block_index(p, helper);
        const auto position = row ? helper.column : helper.row;
        if ((helper.row == target.row && helper.column == target.column)
            || (row && helper.row != target.row) || (!row && helper.column != target.column)
            || std::find(positions.begin(), positions.end(), position) != positions.end()) {
            throw std::invalid_argument("target, duplicate or off-axis repair helper");
        }
        positions.push_back(position);
    }
    const auto configured = profile(p);
    const auto& g = row ? configured.row_generator : configured.column_generator;
    std::vector<int> selected(k * k), inverse(k * k);
    for (std::uint32_t i = 0; i < k; ++i)
        std::copy_n(g.begin() + positions[i] * k, k, selected.begin() + i * k);
    std::vector<std::uint8_t> coefficients(k, 0);
    const auto target_position = row ? target.column : target.row;
    {
        std::lock_guard<std::mutex> lock(native_mutex);
        check_field();
        if (jerasure_invert_matrix(selected.data(), inverse.data(), static_cast<int>(k), 8) != 0)
            throw std::invalid_argument("helper generator matrix is singular");
        for (std::uint32_t j = 0; j < k; ++j)
            for (std::uint32_t t = 0; t < k; ++t)
                coefficients[j] ^= static_cast<std::uint8_t>(galois_single_multiply(
                    g[target_position * k + t], inverse[t * k + j], 8));
    }
    return {generation, axis, target, offset, length, helpers, coefficients, configured.digest};
}

std::vector<Bytes> JerasureCodec::encode(
    const CodingParameters& p, const std::vector<Bytes>& data) {
    validate(p);
    if (data.size() != std::size_t(p.k1) * p.k2)
        throw std::invalid_argument("incorrect number of hierarchical data chunks");
    for (const auto& bytes : data)
        if (bytes.size() != p.chunk_bytes)
            throw std::invalid_argument("data chunks must match configured chunk_bytes");
    const auto configured = profile(p);
    std::vector<AlignedRegion> buffers;
    buffers.reserve(p.block_count());
    for (std::uint32_t row = 0; row < p.k2 + p.m2; ++row) {
        for (std::uint32_t column = 0; column < p.columns_in_row(row); ++column) {
            buffers.emplace_back(p.chunk_bytes);
            if (row < p.k2 && column < p.k1)
                std::copy(data[row * p.k1 + column].begin(),
                          data[row * p.k1 + column].end(), buffers.back().memory.get());
        }
    }
    std::vector<int> row_matrix(configured.row_generator.begin() + p.k1 * p.k1,
                                configured.row_generator.end());
    std::vector<int> column_matrix(configured.column_generator.begin() + p.k2 * p.k2,
                                   configured.column_generator.end());
    {
        std::lock_guard<std::mutex> lock(native_mutex);
        check_field();
        for (std::uint32_t row = 0; row < p.k2; ++row) {
            std::vector<char*> inputs, outputs;
            for (std::uint32_t column = 0; column < p.k1; ++column)
                inputs.push_back(buffers[hrkv_block_index(p, {row, column})].memory.get());
            for (std::uint32_t column = p.k1; column < p.k1 + p.m1; ++column)
                outputs.push_back(buffers[hrkv_block_index(p, {row, column})].memory.get());
            jerasure_matrix_encode(p.k1, p.m1, 8, row_matrix.data(), inputs.data(),
                                   outputs.data(), static_cast<int>(buffers.front().size));
        }
        // Hierarchical protection encodes only original data columns at level 2.
        // The optional full-grid layout remains available for existing fixtures.
        const auto columns = p.layout == CodingLayout::HierarchicalDataOnly ? p.k1 : p.k1 + p.m1;
        for (std::uint32_t column = 0; column < columns; ++column) {
            std::vector<char*> inputs, outputs;
            for (std::uint32_t row = 0; row < p.k2; ++row)
                inputs.push_back(buffers[hrkv_block_index(p, {row, column})].memory.get());
            for (std::uint32_t row = p.k2; row < p.k2 + p.m2; ++row)
                outputs.push_back(buffers[hrkv_block_index(p, {row, column})].memory.get());
            jerasure_matrix_encode(p.k2, p.m2, 8, column_matrix.data(), inputs.data(),
                                   outputs.data(), static_cast<int>(buffers.front().size));
        }
    }
    std::vector<Bytes> encoded;
    encoded.reserve(buffers.size());
    for (const auto& buffer : buffers)
        encoded.emplace_back(buffer.memory.get(), buffer.memory.get() + p.chunk_bytes);
    return encoded;
}

Bytes JerasureCodec::decode_interval(const CodingParameters& p, Version generation,
    RepairAxis axis, BlockCoordinate target, std::uint64_t offset, std::uint64_t length,
    const std::vector<HelperSlice>& helpers) {
    // Reject payload mismatches before native matrix creation or buffer allocation.
    validate(p);
    interval(p, generation, offset, length);
    std::vector<BlockCoordinate> positions;
    std::vector<Bytes> inputs;
    for (const auto& helper : helpers) {
        if (helper.stripe_generation != generation || helper.offset_bytes != offset
            || helper.value.size() != length)
            throw std::invalid_argument("helper version/offset/length differs from requested interval");
        positions.push_back(helper.coordinate);
    }
    const auto plan = plan_decode(p, generation, axis, target, offset, length, positions);
    for (const auto& helper : helpers) inputs.push_back(helper.value);
    return hrkv_weighted_sum(plan.coefficients, inputs);
}

Bytes hrkv_weighted_sum(const std::vector<std::uint8_t>& coefficients,
                      const std::vector<Bytes>& inputs) {
    std::vector<const Bytes*> views; views.reserve(inputs.size());
    for(const auto& input:inputs) views.push_back(&input);
    return hrkv_weighted_sum_views(coefficients,views);
}

Bytes hrkv_weighted_sum_views(const std::vector<std::uint8_t>& coefficients,
                           const std::vector<const Bytes*>& inputs) {
    if (inputs.empty() || inputs.size() > 256 || coefficients.size() != inputs.size())
        throw std::invalid_argument("weighted sum requires 1..256 inputs and matching coefficients");
    if(!inputs.front()) throw std::invalid_argument("null weighted sum input");
    const auto length = inputs.front()->size();
    if (length == 0 || length > max_chunk_bytes)
        throw std::invalid_argument("weighted sum length must be 1..10 MiB");
    if ((inputs.size()+1)*std::uint64_t((length+63)/64*64)>max_codec_grid_bytes)
        throw std::invalid_argument("weighted sum scratch exceeds 1 GiB");
    for (const auto& input : inputs)
        if (!input || input->size() != length) throw std::invalid_argument("weighted sum inputs must have equal length");
    std::vector<AlignedRegion> buffers;
    buffers.reserve(inputs.size() + 1);
    std::vector<char*> pointers;
    for (const auto& input : inputs) {
        buffers.emplace_back(length);
        std::copy(input->begin(), input->end(), buffers.back().memory.get());
        pointers.push_back(buffers.back().memory.get());
    }
    buffers.emplace_back(length);
    char* output = buffers.back().memory.get();
    std::vector<int> native_coefficients(coefficients.begin(), coefficients.end());
    {
        std::lock_guard<std::mutex> lock(native_mutex);
        check_field();
        jerasure_matrix_encode(static_cast<int>(inputs.size()), 1, 8,
            native_coefficients.data(), pointers.data(), &output, static_cast<int>(buffers.back().size));
    }
    return Bytes(output, output + length);
}

}  // namespace hrkv
