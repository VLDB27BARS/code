#include "hrkv/hierarchical_codec.hpp"
#include "hrkv/base64.hpp"
#include "hrkv/config.hpp"
#include "hrkv/hash.hpp"
#include "hrkv/limits.hpp"

#include <nlohmann/json.hpp>

#include <iostream>
#include <limits>
#include <set>
#include <stdexcept>
#include <string>

using namespace hrkv;
using Json = nlohmann::json;
namespace {

void fields(const Json& j, std::initializer_list<const char*> names) {
    if (!j.is_object() || j.size() != names.size())
        throw std::invalid_argument("request object has missing/unknown fields");
    for (const auto* name : names)
        if (!j.contains(name)) throw std::invalid_argument("missing request field");
}

std::uint64_t number(const Json& j, std::uint64_t maximum = std::numeric_limits<std::uint64_t>::max()) {
    if (!j.is_number_unsigned() || j.get<std::uint64_t>() > maximum)
        throw std::invalid_argument("unsigned integer required");
    return j.get<std::uint64_t>();
}

CodingParameters parameters(const Json& j) {
    if (j.contains("layout"))
        fields(j, {"k1", "m1", "k2", "m2", "chunk_bytes", "layout"});
    else
        fields(j, {"k1", "m1", "k2", "m2", "chunk_bytes"});
    CodingParameters result{static_cast<std::uint32_t>(number(j.at("k1"), 255)),
        static_cast<std::uint32_t>(number(j.at("m1"), 255)),
        static_cast<std::uint32_t>(number(j.at("k2"), 255)),
        static_cast<std::uint32_t>(number(j.at("m2"), 255)), number(j.at("chunk_bytes"), max_chunk_bytes)};
    const auto layout = j.value("layout", std::string("full_product_v1"));
    if (layout == "hierarchical_data_only_v1") result.layout = CodingLayout::HierarchicalDataOnly;
    else if (layout != "full_product_v1") throw std::invalid_argument("unknown coding layout");
    return result;
}

Json parameter_json(const CodingParameters& p) {
    Json result = {{"k1", p.k1}, {"m1", p.m1}, {"k2", p.k2}, {"m2", p.m2}, {"chunk_bytes", p.chunk_bytes}};
    if (p.layout == CodingLayout::HierarchicalDataOnly) result["layout"] = "hierarchical_data_only_v1";
    return result;
}

BlockCoordinate coordinate(const Json& j) {
    fields(j, {"row", "column"});
    return {static_cast<std::uint32_t>(number(j.at("row"), std::numeric_limits<std::uint32_t>::max())),
        static_cast<std::uint32_t>(number(j.at("column"), std::numeric_limits<std::uint32_t>::max()))};
}

Json coordinate_json(BlockCoordinate c) { return {{"row", c.row}, {"column", c.column}}; }

RepairAxis axis(const Json& j) {
    if (j == "ROW") return RepairAxis::Row;
    if (j == "COLUMN") return RepairAxis::Column;
    throw std::invalid_argument("axis must be ROW or COLUMN");
}

Json matrix_json(const std::vector<std::uint8_t>& flat, std::uint32_t columns) {
    Json result = Json::array();
    for (std::size_t i = 0; i < flat.size(); i += columns)
        result.push_back(std::vector<std::uint8_t>(flat.begin() + i, flat.begin() + i + columns));
    return result;
}

Json profile_json(const CodecProfile& profile) {
    return {{"status", "OK"}, {"codec_profile_id", codec_profile_id(profile.parameters)},
        {"codec_profile_sha256", hex_encode(profile.digest)},
        {"parameters", parameter_json(profile.parameters)}, {"word_bits", profile.word_bits},
        {"primitive_polynomial", profile.primitive_polynomial},
        {"row_generator", matrix_json(profile.row_generator, profile.parameters.k1)},
        {"column_generator", matrix_json(profile.column_generator, profile.parameters.k2)},
        {"layout", profile.parameters.layout == CodingLayout::HierarchicalDataOnly
            ? "data-row-major/hierarchical-row-major" : "data-row-major/full-grid-row-major"},
        {"sources", {{"jerasure_sha256", hrkv_jerasure_source_sha256},
            {"gf_complete_sha256", hrkv_gf_complete_source_sha256},
            {"jerasure_commit", "de1739cc8483696506829b52e7fda4f6bb195e6a"},
            {"gf_complete_commit", "a6862d10c9db467148f20eef2c6445ac9afd94d8"}}}};
}

Json plan_json(const DecodePlan& plan) {
    Json helpers = Json::array();
    for (std::size_t i = 0; i < plan.helpers.size(); ++i)
        helpers.push_back({{"coordinate", coordinate_json(plan.helpers[i])},
            {"coefficient", plan.coefficients[i]}});
    return {{"status", "OK"}, {"codec_profile_sha256", hex_encode(plan.codec_profile_digest)},
        {"stripe_generation", plan.stripe_generation}, {"target", coordinate_json(plan.target)},
        {"axis", plan.axis == RepairAxis::Row ? "ROW" : "COLUMN"},
        {"offset_bytes", plan.offset_bytes}, {"length_bytes", plan.length_bytes}, {"helpers", helpers}};
}

std::vector<Bytes> byte_inputs(const Json& j) {
    if (!j.is_array() || j.size() > 4096) throw std::invalid_argument("bounded byte input array required");
    std::vector<Bytes> result;
    for (const auto& item : j) {
        if (!item.is_string() || item.get_ref<const std::string&>().size() > ((max_chunk_bytes+2)/3)*4)
            throw std::invalid_argument("input exceeds 10 MiB");
        result.push_back(base64_decode(item.get_ref<const std::string&>()));
        if(result.back().size()>max_chunk_bytes) throw std::invalid_argument("input exceeds 10 MiB");
    }
    return result;
}

Json execute(const Json& j, JerasureCodec& codec) {
    const auto op = j.at("op").get<std::string>();
    if (op == "COMBINE") {
        fields(j, {"op", "coefficients", "inputs_b64"});
        const auto& coefficients = j.at("coefficients");
        if (!coefficients.is_array() || coefficients.size() > 256)
            throw std::invalid_argument("bounded coefficient array required");
        std::vector<std::uint8_t> values;
        for (const auto& coefficient : coefficients)
            values.push_back(static_cast<std::uint8_t>(number(coefficient, 255)));
        const auto result = hrkv_weighted_sum(values, byte_inputs(j.at("inputs_b64")));
        return {{"status", "OK"}, {"value_b64", base64_encode(result)},
            {"value_sha256", hex_encode(sha256(result))}, {"length_bytes", result.size()}};
    }
    const auto p = parameters(j.at("parameters"));
    if (op == "PROFILE") {
        fields(j, {"op", "parameters"});
        return profile_json(codec.profile(p));
    }
    if (op == "ENCODE") {
        fields(j, {"op", "parameters", "data_chunks_b64"});
        const auto grid=p.block_count();
        if(grid*((p.chunk_bytes+2)/3*4+512)+4096>max_codec_json_bytes)
            throw std::invalid_argument("encoded JSON response exceeds 256 MiB; use native codec API for this grid");
        const auto blocks = codec.encode(p, byte_inputs(j.at("data_chunks_b64")));
        Json result = Json::array();
        for (std::uint32_t r = 0; r < p.k2 + p.m2; ++r) {
            for (std::uint32_t c = 0; c < p.columns_in_row(r); ++c) {
                const BlockCoordinate coord{r, c};
                const auto role = hrkv_block_role(p, coord);
                const char* name = role == ChunkRole::Data ? "DATA" : role == ChunkRole::RowParity ? "ROW_PARITY"
                    : role == ChunkRole::ColumnParity ? "COLUMN_PARITY" : "CROSS_PARITY";
                const auto index = hrkv_block_index(p, coord);
                result.push_back({{"coordinate", coordinate_json(coord)}, {"full_index", index}, {"role", name},
                    {"value_b64", base64_encode(blocks[index])}, {"sha256", hex_encode(sha256(blocks[index]))}});
            }
        }
        return {{"status", "OK"}, {"codec_profile_sha256", hex_encode(codec.profile(p).digest)}, {"blocks", result}};
    }
    if (op != "PLAN" && op != "DECODE") throw std::invalid_argument("unknown codec operation");
    fields(j, {"op", "parameters", "stripe_generation", "axis", "target", "offset_bytes", "length_bytes", "helpers"});
    const auto generation = number(j.at("stripe_generation"));
    const auto chosen_axis = axis(j.at("axis"));
    const auto target = coordinate(j.at("target"));
    const auto offset = number(j.at("offset_bytes")), length = number(j.at("length_bytes"));
    const auto& helpers = j.at("helpers");
    if (!helpers.is_array() || helpers.size() > 255)
        throw std::invalid_argument("bounded helper array required");
    std::vector<BlockCoordinate> positions;
    std::vector<HelperSlice> slices;
    for (const auto& helper : helpers) {
        if (op == "PLAN") {
            positions.push_back(coordinate(helper));
        } else {
            fields(helper, {"coordinate", "stripe_generation", "offset_bytes", "value_b64"});
            const auto position = coordinate(helper.at("coordinate"));
            const auto payload = byte_inputs(Json::array({helper.at("value_b64")}));
            slices.push_back({position, number(helper.at("stripe_generation")), number(helper.at("offset_bytes")), payload.front()});
            positions.push_back(position);
        }
    }
    const auto plan = codec.plan_decode(p, generation, chosen_axis, target, offset, length, positions);
    auto result = plan_json(plan);
    if (op == "DECODE") {
        const auto value = codec.decode_interval(p, generation, chosen_axis, target, offset, length, slices);
        result["value_b64"] = base64_encode(value);
        result["value_sha256"] = hex_encode(sha256(value));
    }
    return result;
}

Json parse(const std::string& line) {
    std::vector<std::set<std::string>> keys;
    const auto callback = [&](int depth, Json::parse_event_t event, Json& value) {
        if (depth > 16) throw std::invalid_argument("JSON nesting exceeds limit");
        if (event == Json::parse_event_t::object_start) keys.emplace_back();
        if (event == Json::parse_event_t::key && !keys.back().insert(value.get<std::string>()).second)
            throw std::invalid_argument("duplicate JSON field");
        if (event == Json::parse_event_t::object_end) keys.pop_back();
        return true;
    };
    return Json::parse(line, callback);
}

bool read_line(std::string& line, bool& oversized) {
    constexpr std::size_t limit = max_codec_json_bytes;
    line.clear(); oversized = false;
    char ch{};
    bool any = false;
    while (std::cin.get(ch)) {
        any = true;
        if (ch == '\n') break;
        if (line.size() < limit) line.push_back(ch); else oversized = true;
    }
    return any;
}

}  // namespace

int main(int argc, char** argv) {
    try {
        JerasureCodec codec;
        if (argc == 2 && std::string(argv[1]) == "profile") {
            std::cout << profile_json(codec.profile(CodingParameters{})).dump(2) << '\n';
            return 0;
        }
        if (argc != 2 || std::string(argv[1]) != "serve") {
            std::cerr << "Usage: hrkv-codec profile | serve\n";
            return 2;
        }
        std::string line;
        bool oversized{};
        while (read_line(line, oversized)) {
            Json response;
            try {
                if (oversized) throw std::invalid_argument("JSONL request exceeds 256 MiB");
                response = execute(parse(line), codec);
            } catch (const std::invalid_argument& error) {
                response = {{"status", "INVALID_ARGUMENT"}, {"message", error.what()}};
            } catch (const ConfigError& error) {
                response = {{"status", "INVALID_ARGUMENT"}, {"message", error.what()}};
            } catch (const Json::exception& error) {
                response = {{"status", "INVALID_ARGUMENT"}, {"message", error.what()}};
            } catch (const std::exception& error) {
                response = {{"status", "INTERNAL_ERROR"}, {"message", error.what()}};
            }
            std::cout << response.dump() << std::endl;
        }
        return 0;
    } catch (const std::exception& error) {
        std::cerr << error.what() << '\n';
        return 1;
    }
}
