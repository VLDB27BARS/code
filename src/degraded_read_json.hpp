#pragma once
#include "hrkv/contracts.hpp"
#include "hrkv/hash.hpp"
#include <nlohmann/json.hpp>

namespace hrkv {
inline const char* hrkv_axis_name(RepairAxis axis) { return axis==RepairAxis::Row?"ROW":"COLUMN"; }
inline const char* hrkv_role_name(ChunkRole role) {
    return role==ChunkRole::Data?"DATA":role==ChunkRole::RowParity?"ROW_PARITY":role==ChunkRole::ColumnParity?"COLUMN_PARITY":"CROSS_PARITY";
}
inline nlohmann::json degraded_read_json(const DegradedReadTrace& trace,bool details=false) {
    using Json=nlohmann::json;
    Json attempts=Json::array(),selected=Json::array();
    for(const auto& attempt:trace.attempts) {
        Json current={{"axis",hrkv_axis_name(attempt.axis)},{"required_helpers",attempt.required_helpers},
            {"selected_helpers",attempt.selected.size()},{"probed_helpers",attempt.probes.size()},
            {"outcome",attempt.outcome},{"elapsed_us",attempt.elapsed_us}};
        Json chosen=Json::array();
        for(const auto& helper:attempt.selected) chosen.push_back({{"row",helper.coordinate.row},{"column",helper.coordinate.column},
            {"node_id",helper.node_id},{"role",hrkv_role_name(helper.role)},{"coefficient",helper.coefficient}});
        if(attempt.outcome=="RECOVERED") selected=chosen;
        if(details) {
            current["selected"]=chosen; Json probes=Json::array();
            for(const auto& probe:attempt.probes) {
                Json items=Json::array();
                for(const auto& item:probe.items) items.push_back({{"internal_key",item.internal_key},
                    {"object_digest",item.object_digest?Json(hex_encode(*item.object_digest)):Json(nullptr)},
                    {"expected_value_bytes",item.expected_value_bytes},{"expected_sha256",hex_encode(item.expected_value_digest)},
                    {"actual_sha256",item.actual_value_digest?Json(hex_encode(*item.actual_value_digest)):Json(nullptr)},
                    {"outcome",item.outcome},{"payload_received_bytes",item.payload_received_bytes},
                    {"socket_sent_bytes",item.socket_sent_bytes},{"socket_received_bytes",item.socket_received_bytes},{"elapsed_us",item.elapsed_us}});
                probes.push_back({{"row",probe.coordinate.row},{"column",probe.coordinate.column},{"node_id",probe.node_id},
                    {"role",hrkv_role_name(probe.role)},{"outcome",probe.outcome},{"items",std::move(items)}});
            }
            current["probes"]=std::move(probes);
        }
        attempts.push_back(std::move(current));
    }
    return {{"attempted",trace.attempted},{"success",trace.success},{"reason",trace.reason},
        {"stripe_id",trace.stripe_id?Json(hex_encode(*trace.stripe_id)):Json(nullptr)},
        {"stripe_generation",trace.stripe_id?Json(1):Json(nullptr)},
        {"target",trace.target?Json{{"row",trace.target->row},{"column",trace.target->column}}:Json(nullptr)},
        {"codec_profile_sha256",trace.stripe_id?Json(hex_encode(trace.codec_profile_digest)):Json(nullptr)},
        {"offset_bytes",trace.offset_bytes},{"length_bytes",trace.length_bytes},
        {"axis",trace.axis?Json(hrkv_axis_name(*trace.axis)):Json(nullptr)},
        {"selected_helpers",std::move(selected)},{"attempts",std::move(attempts)},
        {"helper_gets",trace.helper_gets},{"helper_payload_received_bytes",trace.helper_payload_received_bytes},
        {"helper_socket_sent_bytes",trace.helper_socket_sent_bytes},{"helper_socket_received_bytes",trace.helper_socket_received_bytes},
        {"mathematical_input_bytes",trace.mathematical_input_bytes},{"elapsed_us",trace.elapsed_us},{"decode_us",trace.decode_us},
        {"helper_value_source","MEMCACHED_ONLY"},{"full_parity_item_get",true},{"cross_request_value_reuse",false}};
}
} // namespace hrkv
