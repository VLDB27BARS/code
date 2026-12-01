#pragma once
#include "hrkv/encoding.hpp"
#include "hrkv/hash.hpp"
#include <nlohmann/json.hpp>
namespace hrkv {
inline nlohmann::json encoding_result_json(const EncodingResult& r) {
    return {{"status",status_name(r.status)},{"attempted",r.attempted},{"committed",r.committed},
        {"stripe_id",r.stripe_id?nlohmann::json(hex_encode(*r.stripe_id)):nlohmann::json(nullptr)},
        {"data_cache_refills",r.data_cache_refills},{"parity_writes",r.parity_writes},{"verified_blocks",r.verified_blocks},
        {"elapsed_us",r.elapsed_us},{"budget_exhausted",r.budget_exhausted}};
}
inline nlohmann::json encoding_json(const Config& c,const EncodingLoad& loaded) {
    using Json=nlohmann::json; Json stripes=Json::array(); std::uint64_t committed=0;
    for(const auto& s:loaded.stripes) {
        Json blocks=Json::array();
        for(const auto& b:s.blocks) {
            const char* role=b.role==ChunkRole::Data?"DATA":b.role==ChunkRole::RowParity?"ROW_PARITY":b.role==ChunkRole::ColumnParity?"COLUMN_PARITY":"CROSS_PARITY";
            blocks.push_back({{"row",b.coordinate.row},{"column",b.coordinate.column},{"role",role},{"node_id",b.node_id},
                {"chunk_id",hex_encode(b.chunk_id)},{"chunk_generation",1},{"location_epoch",1},
                {"sha256",b.digest?Json(hex_encode(*b.digest)):Json(nullptr)},
                {"internal_key",b.role==ChunkRole::Data?Json(nullptr):Json(parity_item_key(c.dataset_id,s.stripe_id,b.coordinate))}});
        }
        if(s.committed) ++committed;
        stripes.push_back({{"stripe_id",hex_encode(s.stripe_id)},{"sequence",s.sequence},{"stripe_generation",1},
            {"state",s.committed?"COMMITTED":"SEALED"},{"codec_profile_sha256",hex_encode(s.profile_digest)},
            {"attempts",s.attempts},{"last_error",s.last_error},{"blocks",std::move(blocks)}});
    }
    return {{"status",status_name(loaded.status)},{"coding_enabled",c.coding.enabled},{"dataset_id",hex_encode(c.dataset_id)},
        {"committed_stripes",committed},{"pending_stripes",loaded.stripes.size()-committed},{"stripes",std::move(stripes)}};
}
}
