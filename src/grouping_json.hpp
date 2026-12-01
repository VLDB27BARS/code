#pragma once
#include "hrkv/config.hpp"
#include "hrkv/contracts.hpp"
#include "hrkv/hash.hpp"
#include "hrkv/encoding.hpp"
#include <nlohmann/json.hpp>
#include <map>

namespace hrkv {
inline nlohmann::json membership_json(const std::optional<ChunkMembership>& member) {
    if (!member) return nullptr;
    return {{"chunk_id",hex_encode(member->chunk_id)},{"chunk_generation",member->chunk_generation},
        {"offset_bytes",member->offset_bytes}};
}
inline nlohmann::json grouping_json(const Config& config,const GroupingLoad& loaded,
                                   const std::vector<ObjectIndex>& directory={},const EncodingLoad& encoding={Status::Ok,{}}) {
    using Json=nlohmann::json;
    std::map<Digest,const ObjectIndex*> identities;
    for (const auto& object:directory) identities.emplace(object.key_digest,&object);
    std::map<NodeId,Json> nodes;
    for (const auto& node:config.nodes) if (node.role==NodeRole::Active)
        nodes[node.id]={{"node_id",node.id},{"objects",0},{"sealed_chunks",0},{"open_chunks",0},{"waiting_objects",0},{"buffer_value_bytes",0}};
    Json chunks=Json::array(); std::uint64_t sealed=0,waiting=0,buffer=0;
    auto printable=[](const Bytes& bytes)->Json {
        for (auto c:bytes) if (c<32 || c>126) return nullptr;
        return std::string(bytes.begin(),bytes.end());
    };
    for (const auto& group:loaded.chunks) {
        const auto& c=group.index; const bool full=c.state==ChunkState::Sealed;
        Json members=Json::array();
        for (const auto& member:c.members) {
            Json m={{"ordinal",members.size()},{"key_digest",hex_encode(member.key_digest)},
                {"object_version",member.object_version},{"offset_bytes",member.offset_bytes},{"length_bytes",member.length_bytes}};
            auto identity=identities.find(member.key_digest);
            if (identity!=identities.end()) {
                const auto& i=identity->second->identity;
                m["table_hex"]=hex_encode(i.table); m["key_hex"]=hex_encode(i.key);
                m["table"]=printable(i.table); m["key"]=printable(i.key);
            }
            members.push_back(std::move(m));
        }
        chunks.push_back({{"chunk_id",hex_encode(c.chunk_id)},{"node_id",c.location.actual_node},
            {"node_sequence",group.node_sequence},{"chunk_generation",c.chunk_generation},
            {"state",full?"SEALED":"OPEN"},{"capacity_bytes",c.chunk_bytes},{"used_bytes",c.used_bytes},
            {"remaining_capacity_bytes",c.chunk_bytes-c.used_bytes},{"padding_bytes",0},
            {"member_count",c.members.size()},{"chunk_sha256",full?Json(hex_encode(c.padded_chunk_digest)):Json(nullptr)},
            {"buffer_value_bytes",group.open_value_bytes.size()},
            {"buffer_value_sha256",full?Json(nullptr):Json(hex_encode(sha256(group.open_value_bytes)))},
            {"stripe_id",nullptr},{"encoded",false},{"members",std::move(members)}});
        for(const auto& stripe:encoding.stripes) for(const auto& block:stripe.blocks)
            if(block.role==ChunkRole::Data && block.chunk_id==c.chunk_id) {
                chunks.back()["stripe_id"]=hex_encode(stripe.stripe_id);
                chunks.back()["encoded"]=stripe.committed;
                chunks.back()["coordinate"]={{"row",block.coordinate.row},{"column",block.coordinate.column}};
            }
        auto& node=nodes.at(c.location.actual_node);
        node["objects"]=node["objects"].get<std::uint64_t>()+c.members.size();
        const char* count=full?"sealed_chunks":"open_chunks";
        node[count]=node[count].get<std::uint64_t>()+1;
        if (full) ++sealed;
        else {
            waiting+=c.members.size(); buffer+=group.open_value_bytes.size();
            node["waiting_objects"]=c.members.size(); node["buffer_value_bytes"]=group.open_value_bytes.size();
        }
    }
    Json node_rows=Json::array(); for (auto& node:nodes) node_rows.push_back(std::move(node.second));
    return {{"status",status_name(loaded.status)},{"grouping_enabled",config.grouping.enabled},
        {"dataset_id",hex_encode(config.dataset_id)},{"seal_policy","full_only"},{"value_bytes",config.grouping.value_bytes},
        {"chunk_bytes",config.coding.parameters.chunk_bytes},{"sealed_chunks",sealed},
        {"open_chunks",loaded.chunks.size()-sealed},{"waiting_objects",waiting},{"buffer_value_bytes",buffer},
        {"padding_bytes",0},{"coding_enabled",config.coding.enabled},{"nodes",std::move(node_rows)},{"chunks",std::move(chunks)}};
}
} // namespace hrkv
