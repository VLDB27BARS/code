#include "worker_rpc.hpp"
#include "hrkv/base64.hpp"
#include "hrkv/metadata_store.hpp"
#include "hrkv/repair.hpp"
#include "hrkv/hierarchical_codec.hpp"
#include <algorithm>
#include <fstream>
#include <iostream>
#include <map>
#include <random>
#include <set>

using namespace hrkv;
namespace rpc=hrkv::worker_rpc;
using Json=rpc::Json;
namespace {
struct RepairError:std::runtime_error { Status status; RepairError(Status s,const char* e):std::runtime_error(e),status(s) {} };
void ok(Status s,const char* e) { if(s!=Status::Ok) throw RepairError(s,e); }
std::uint64_t elapsed(Deadline start) {
    return std::chrono::duration_cast<std::chrono::microseconds>(std::chrono::steady_clock::now()-start).count();
}
Id128 random_id() { std::random_device r; Id128 id{}; for(auto& b:id) b=r(); return id; }
std::uint32_t argument_number(const std::string& s) {
    const auto n=std::stoull(s); if(n>UINT32_MAX || s!=std::to_string(n)) throw ConfigError("Unsigned coordinate required");
    return n;
}
#include "repair_session.hpp"
void save(const std::filesystem::path& path,const Json& j) {
    if (compact_output) return;
    std::ofstream f(path); f.exceptions(std::ios::badbit|std::ios::failbit); f<<j.dump(2)<<'\n';
}
#include "repair_membership.hpp"
#include "repair_dual_pipeline_cli.hpp"
#include "repair_cooperative_cli.hpp"
}
int repair_block(const std::string& command, const Args& args,
                 RepairSession& session, Json& result) {
    std::filesystem::path run;
    try {
        for(const auto& a:args) if(!std::set<std::string>{"--config","--workers","--stripe","--row","--column","--axis","--decoder-node","--request-id","--output-dir","--project-root","--mode","--packet-bytes","--helper-nodes","--row-objects","--column-objects","--row-helper-nodes","--column-helper-nodes","--row-decoder-node","--column-decoder-node"}.count(a.first)) throw ConfigError("Unknown repair argument");
        const auto mode=args.count("--mode")?args.at("--mode"):"CENTRAL";
        if(mode!="CENTRAL" && mode!="DIRECT" && mode!="PIPELINE" && mode!="COOPERATIVE" && mode!="DUAL_PIPELINE") throw ConfigError("Unknown repair mode");
        const bool cooperative=mode=="COOPERATIVE" || mode=="DUAL_PIPELINE";
        const bool pipeline=mode=="PIPELINE",direct=mode=="DIRECT";
        if(((pipeline || direct || cooperative) && args.count("--decoder-node")) || (!pipeline && !cooperative && args.count("--packet-bytes")))
            throw ConfigError("decoder-node applies to CENTRAL; packet-bytes to PIPELINE");
        const auto& c=session.config;
        const auto& settings=session.settings;
        const auto& coding=c.coding.parameters;
        RepairRequest request; request.pipeline=pipeline; request.direct_target=direct; request.dual_pipeline=mode=="DUAL_PIPELINE";
        request.stripe_id=parse_id128(args.at("--stripe"));
        request.target={argument_number(args.at("--row")),argument_number(args.at("--column"))};
        if(cooperative?(args.at("--axis")!="BOTH"):(args.at("--axis")!="ROW" && args.at("--axis")!="COLUMN")) throw ConfigError("Repair axis/mode mismatch");
        if(cooperative && args.count("--helper-nodes")) throw ConfigError("Use separate row/column helpers for cooperative repair");
        if(!cooperative) for(const auto& a:args) if(a.first=="--row-objects" || a.first=="--column-objects" || a.first=="--row-helper-nodes"
            || a.first=="--column-helper-nodes" || a.first=="--row-decoder-node" || a.first=="--column-decoder-node") throw ConfigError("Cooperative argument on single-axis repair");
        request.axis=cooperative?RepairAxis::Both:args.at("--axis")=="ROW"?RepairAxis::Row:RepairAxis::Column;
        request.request_id=args.count("--request-id")?parse_id128(args.at("--request-id")):random_id();
        if(hrkv_block_role(coding,request.target)!=ChunkRole::Data) throw ConfigError("Repair target must be a data block");
        const auto packet=pipeline?(args.count("--packet-bytes")?argument_number(args.at("--packet-bytes")):std::min<std::uint64_t>(16384,coding.chunk_bytes)):0;
        if(pipeline && (!packet || packet>coding.chunk_bytes)) throw ConfigError("Packet bytes must be in 1..chunk_bytes");
        if(pipeline && (coding.chunk_bytes+packet-1)/packet>max_pipeline_packets)
            throw ConfigError("Pipeline packet count exceeds 262144");
        const auto base=args.count("--output-dir")?std::filesystem::path(args.at("--output-dir")):c.project_root/"results/repair";
        run=base/hex_encode(random_id()); if(!compact_output && !std::filesystem::create_directories(run)) throw ConfigError("Repair run exists");
        save(run/"resolved-config.json",Json::parse(c.sanitized_json));
        result={{"stage","repair"},{"mode",mode},{"status","BACKEND_UNAVAILABLE"},{"request_id",hex_encode(request.request_id)},
            {"dataset_id",hex_encode(c.dataset_id)},{"stripe_id",hex_encode(request.stripe_id)},
            {"target",rpc::coordinate_json(request.target)},{"axis",args.at("--axis")},{"run_dir",run.string()},
            {"offset_bytes",0},{"length_bytes",coding.chunk_bytes},{"helper_values_source","MEMCACHED_ONLY"},
            {"coordinator_value_payload_bytes",0},{"coordinator_decode",false},
            {"control_rpc_sent_bytes",0},{"control_rpc_received_bytes",0},{"relocated",false},{"location_epoch",1},{"stripe_generation",1},
            {"helper_rpc_sent_bytes",0},{"helper_rpc_received_bytes",0},
            {"helper_payload_bytes",0},{"helper_cache_socket_sent_bytes",0},{"helper_cache_socket_received_bytes",0},
            {"helper_get_calls",0},{"worker_slice_bytes",0},{"mathematical_input_bytes",0},{"probes",Json::array()}};
        const auto start=std::chrono::steady_clock::now(),deadline=session.get_deadline(start);
        const auto& encoding=session.encoding;
        const auto& objects=session.objects;
        const auto& chunks=session.chunks;
        const auto found=std::find_if(encoding.stripes.begin(),encoding.stripes.end(),[&](const auto& s){return s.stripe_id==request.stripe_id;});
        if(found==encoding.stripes.end() || !found->committed) throw RepairError(Status::InvalidArgument,"STRIPE_NOT_COMMITTED");
        const auto& stripe=*found; const auto& target=stripe.blocks.at(hrkv_block_index(coding,request.target));
        auto members=[&](const EncodingBlock& b) {
            std::vector<ObjectIndex> values;
            if(b.role!=ChunkRole::Data) return values;
            const auto group=chunks.find(b.chunk_id);
            if(group==chunks.end() || !b.digest || group->second->state!=ChunkState::Sealed
                || group->second->location.actual_node!=b.node_id || group->second->padded_chunk_digest!=*b.digest)
                throw RepairError(Status::IntegrityError,"HELPER_METADATA_INTEGRITY");
            for(const auto& m:group->second->members) {
                const auto o=objects.find(m.key_digest);
                if(o==objects.end() || !o->second->membership || o->second->membership->chunk_id!=b.chunk_id
                    || o->second->membership->offset_bytes!=m.offset_bytes || o->second->value_length_bytes!=m.length_bytes
                    || o->second->object_version!=m.object_version || o->second->location.actual_node!=b.node_id)
                    throw RepairError(Status::IntegrityError,"HELPER_MEMBER_INTEGRITY");
                values.push_back(*o->second);
            }
            return values;
        };
        const auto target_objects=members(target);
        result["target_node_id"]=target.node_id; result["target_chunk_id"]=hex_encode(target.chunk_id);
        result["target_sha256"]=hex_encode(*target.digest); result["target_object_count"]=target_objects.size();
        result["profile_sha256"]=hex_encode(stripe.profile_digest); result["metadata_us"]=elapsed(start);
        auto envelope=[&](const EncodingBlock& block,const char* op) {
            Json member_json=Json::array();
            const auto objects=members(block);
            if(!objects.empty()) {
                Bytes packed; packed.reserve(objects.size()*64);
                for(const auto& o:objects) {
                    packed.insert(packed.end(),o.key_digest.begin(),o.key_digest.end());
                    packed.insert(packed.end(),o.value_digest.begin(),o.value_digest.end());
                }
                member_json={{"format","fixed-v1"},{"count",objects.size()},{"records_b64",base64_encode(packed)}};
            } else for(const auto& o:objects) member_json.push_back({{"key_digest",hex_encode(o.key_digest)},
                {"object_version",o.object_version},{"offset_bytes",o.membership->offset_bytes},
                {"length_bytes",o.value_length_bytes},{"value_sha256",hex_encode(o.value_digest)}});
            const auto remaining=std::chrono::duration_cast<std::chrono::milliseconds>(deadline-std::chrono::steady_clock::now()).count();
            if(remaining<=0) throw RepairError(Status::BackendUnavailable,"REPAIR_TIMEOUT");
            return Json{{"rpc_version",1},{"op",op},{"request_id",hex_encode(request.request_id)},
                {"dataset_id",hex_encode(c.dataset_id)},{"stripe_id",hex_encode(stripe.stripe_id)},{"stripe_generation",1},
                {"profile_sha256",hex_encode(stripe.profile_digest)},{"node_id",block.node_id},{"location_epoch",1},
                {"coordinate",rpc::coordinate_json(block.coordinate)},{"chunk_id",hex_encode(block.chunk_id)},
                {"block_sha256",hex_encode(*block.digest)},{"role",rpc::role_name(block.role)},
                {"offset_bytes",0},{"length_bytes",coding.chunk_bytes},{"budget_ms",std::min<std::int64_t>(remaining,settings.rpc_timeout_ms)},
                {"members",std::move(member_json)}};
        };
        if(cooperative) {
            auto job=cooperative_job(c,request,stripe,target,settings,args,envelope);
            perform_cooperative(result,std::move(job),request,c,settings,target,target_objects,start,deadline,run,command);
            result["elapsed_us"]=elapsed(start); save(run/"result.json",result); 
            return result.at("status")=="OK"?0:1;
        }
        std::vector<const EncodingBlock*> candidates;
        for(const auto& block:stripe.blocks) {
            if(block.node_id==target.node_id) continue;
            if(request.axis==RepairAxis::Row?block.coordinate.row!=target.coordinate.row:block.coordinate.column!=target.coordinate.column) continue;
            candidates.push_back(&block);
        }
        if(candidates.empty()) throw RepairError(Status::IntegrityError,"NO_HELPER_CANDIDATES");
        if(pipeline || direct || args.count("--helper-nodes")) {
            const auto required=request.axis==RepairAxis::Row?coding.k1:coding.k2;
            std::vector<const EncodingBlock*> ordered;
            if(args.count("--helper-nodes")) {
                const auto& list=args.at("--helper-nodes"); std::size_t begin=0; std::set<NodeId> unique;
                while(begin<list.size()) {
                    const auto end=list.find(',',begin); const auto node=argument_number(list.substr(begin,end==std::string::npos?end:end-begin));
                    const auto h=std::find_if(candidates.begin(),candidates.end(),[&](const auto* b){return b->node_id==node;});
                    if(h==candidates.end() || !unique.insert(node).second) throw ConfigError("Helper must be a distinct same-axis surviving node");
                    ordered.push_back(*h);
                    if(end==std::string::npos) break;
                    begin=end+1; if(begin==list.size()) throw ConfigError("Empty helper ID");
                }
            } else if(candidates.size()>=required) ordered.assign(candidates.begin(),candidates.begin()+required);
            if(ordered.size()!=required) throw ConfigError("Explicit helper selection requires exactly k helpers");
            candidates=std::move(ordered);
        }
        const auto decoder=direct?target.node_id:args.count("--decoder-node")?argument_number(args.at("--decoder-node")):candidates.front()->node_id;
        if(((decoder==target.node_id)!=direct) || !std::any_of(c.nodes.begin(),c.nodes.end(),[&](const auto& n){return n.id==decoder && n.role==NodeRole::Active;}))
            throw RepairError(Status::InvalidArgument,"DECODER_LOCATION_MISMATCH");
        request.decoder_node=decoder;
        Json job={{"rpc_version",1},{"op",direct?"REPAIR_DIRECT":pipeline?"REPAIR_PIPELINE":"REPAIR_BLOCK"},{"request_id",hex_encode(request.request_id)},
            {"dataset_id",hex_encode(c.dataset_id)},{"decoder_node_id",decoder},{"axis",args.at("--axis")},
            {"target",envelope(target,"READ_INTERVAL")},{"helpers",Json::array()},
            {"budget_ms",settings.repair_timeout_ms},{"plan_sha256",""}};
        for(const auto* helper:candidates) job["helpers"].push_back(envelope(*helper,"READ_INTERVAL"));
        if(pipeline) {
            job["pipeline_protocol"]=rpc::pipeline_protocol;
            std::vector<BlockCoordinate> coords; for(const auto* h:candidates) coords.push_back(h->coordinate);
            job["packet_bytes"]=packet;
            job["coefficients"]=JerasureCodec{}.plan_decode(coding,1,request.axis,request.target,0,coding.chunk_bytes,coords).coefficients;
            result["packet_bytes"]=packet; result["packet_count"]=(coding.chunk_bytes+packet-1)/packet;
        }
        request.execution_digest=rpc::plan_digest(job); job["plan_sha256"]=hex_encode(*request.execution_digest);
        if(job.dump().size()>rpc::frame_limit) throw ConfigError("Repair descriptor exceeds RPC frame limit");
        result["decoder_node_id"]=decoder; result["plan_sha256"]=job.at("plan_sha256");
        save(run/"target.json",job.at("target")); save(run/"plan.json",job);
        if(command=="plan") {
            result["status"]="OK"; result["plan_only"]=true; result["target_metadata"]=job.at("target"); result["repair_plan"]=job;
            result["elapsed_us"]=elapsed(start); save(run/"result.json",result);  return 0;
        }
        try {
            std::ofstream events(compact_output ? std::filesystem::path("/dev/null") : run/"worker-events.jsonl"); events.exceptions(std::ios::badbit|std::ios::failbit);
            const auto remaining=std::chrono::duration_cast<std::chrono::milliseconds>(deadline-std::chrono::steady_clock::now()).count();
            if(remaining<=0) throw RepairError(Status::BackendUnavailable,"REPAIR_TIMEOUT");
            job["budget_ms"]=static_cast<std::uint64_t>(remaining);
            rpc::WireMetrics wire; Json reply;
            Json timing={{"clock_domain",rpc::clock_domain()},{"repair_started_ns",rpc::now_ns()}};
            result["timing"]=timing;
            try {
                reply=pipeline?call_registered_pipeline(job,settings,settings.endpoints.at(decoder),deadline,wire,result["membership"])
                    :rpc::call(settings.endpoints.at(decoder),job,deadline,wire);
            }
            catch(...) {
                result["control_rpc_sent_bytes"]=wire.sent; result["control_rpc_received_bytes"]=wire.received;
                events<<Json{{"phase","CONTROL"},{"request",job},{"status","UNAVAILABLE"},
                    {"rpc_sent_bytes",wire.sent},{"rpc_received_bytes",wire.received}}.dump()<<'\n'; events.flush(); throw;
            }
            result["control_rpc_sent_bytes"]=wire.sent; result["control_rpc_received_bytes"]=wire.received;
            timing["reply_received_ns"]=rpc::now_ns();
            timing["completion_protocol"]=rpc::completion_protocol;
            timing["set_complete_received_ns"]=wire.set_complete_received_ns;
            result["set_complete_event"]=wire.set_complete;
            result["timing"]=timing;
            events<<Json{{"phase","CONTROL"},{"request",job},{"response",reply},
                {"rpc_sent_bytes",wire.sent},{"rpc_received_bytes",wire.received}}.dump()<<'\n'; events.flush();
            if(rpc::without_payload(reply)!=reply) throw RepairError(Status::IntegrityError,"VALUE_RETURNED_TO_COORDINATOR");
            result["completed_receipt"]=reply;
            if(reply.at("request_sha256")!=hex_encode(sha256(job.dump()))) throw RepairError(Status::IntegrityError,"WORKER_REPLY_BINDING");
            for(const auto* field:{"probes","selected_helpers","helper_payload_bytes","helper_get_calls","helper_cache_socket_sent_bytes",
                "helper_cache_socket_received_bytes","helper_rpc_sent_bytes","helper_rpc_received_bytes","remote_helper_payload_bytes",
                "local_input_bytes","worker_slice_bytes","mathematical_input_bytes","helper_us","decode_us","writeback_us",
                "writeback","writeback_payload_bytes","writeback_rpc_sent_bytes","writeback_rpc_received_bytes","execution_us"})
                if(reply.contains(field)) result[field]=reply.at(field);
            for(const auto* field:{"writeback_local","restored_bytes","target_received_payload_bytes","total_worker_payload_bytes","helper_fetch_concurrent"})
                if(reply.contains(field)) result[field]=reply.at(field);
            if(pipeline) for(const auto* field:{"stages","hops","pipeline_helper_payload_bytes","pipeline_total_payload_bytes","pipeline_rpc_sent_bytes","pipeline_rpc_received_bytes",
                "pipeline_protocol","prepare_hops","pipeline_prepare_rpc_sent_bytes","pipeline_prepare_rpc_received_bytes"})
                if(reply.contains(field)) result[field]=reply.at(field);
            if(reply.at("status")!="OK") throw RepairError(Status::BackendUnavailable,reply.value("error",std::string("WORKER_REPAIR_FAILED")).c_str());
            if(reply.at("rpc_version")!=1 || reply.at("request_id")!=hex_encode(request.request_id)
                || rpc::number(reply.at("decoder_node_id"))!=decoder || rpc::number(reply.at("node_id"))!=decoder
                || reply.at("plan_sha256")!=hex_encode(*request.execution_digest) || reply.at("axis")!=args.at("--axis")
                || reply.at("target")!=rpc::coordinate_json(request.target) || rpc::number(reply.at("target_node_id"))!=target.node_id
                || reply.at("target_sha256")!=hex_encode(*target.digest)) throw RepairError(Status::IntegrityError,"WORKER_RECEIPT_CONTEXT");
            const auto& selected=reply.at("selected_helpers"); const auto required=request.axis==RepairAxis::Row?coding.k1:coding.k2;
            if(!selected.is_array() || selected.size()!=required) throw RepairError(Status::IntegrityError,"WORKER_HELPER_COUNT");
            std::vector<BlockCoordinate> positions; std::set<NodeId> selected_nodes; std::uint64_t local=0;
            for(const auto& h:selected) {
                const auto coordinate=rpc::coordinate(h.at("coordinate"));
                const auto found_helper=std::find_if(candidates.begin(),candidates.end(),[&](const auto* b){return b->coordinate.row==coordinate.row && b->coordinate.column==coordinate.column;});
                if(found_helper==candidates.end() || !selected_nodes.insert((*found_helper)->node_id).second
                    || rpc::number(h.at("node_id"))!=(*found_helper)->node_id || h.at("role")!=rpc::role_name((*found_helper)->role)
                    || h.at("slice_sha256")!=hex_encode(*(*found_helper)->digest) || h.at("local")!=((*found_helper)->node_id==decoder))
                    throw RepairError(Status::IntegrityError,"WORKER_HELPER_BINDING");
                positions.push_back(coordinate); if((*found_helper)->node_id==decoder) local+=coding.chunk_bytes;
            }
            // Verify coefficients and bounds only; no byte decode occurs here.
            const auto plan=JerasureCodec{}.plan_decode(coding,1,request.axis,request.target,0,coding.chunk_bytes,positions);
            for(std::size_t i=0;i<selected.size();++i) if(rpc::number(selected[i].at("coefficient"),255)!=plan.coefficients[i])
                throw RepairError(Status::IntegrityError,"WORKER_COEFFICIENT_MISMATCH");
            const auto mathematical=required*coding.chunk_bytes;
            if(rpc::number(reply.at("local_input_bytes"))!=local || rpc::number(reply.at("mathematical_input_bytes"))!=mathematical
                || rpc::number(reply.at("worker_slice_bytes"))!=mathematical || rpc::number(reply.at("remote_helper_payload_bytes"))!=mathematical-local
                || rpc::number(reply.at("writeback_payload_bytes"))!=(direct?0:coding.chunk_bytes))
                throw RepairError(Status::IntegrityError,"WORKER_BYTE_LEDGER");
            if(direct) {
                if(reply.at("mode")!="DIRECT" || reply.at("helper_fetch_concurrent")!=true || reply.at("writeback_local")!=true
                    || rpc::number(reply.at("restored_bytes"))!=coding.chunk_bytes || rpc::number(reply.at("target_received_payload_bytes"))!=mathematical
                    || rpc::number(reply.at("total_worker_payload_bytes"))!=mathematical
                    || rpc::number(reply.at("writeback_rpc_sent_bytes")) || rpc::number(reply.at("writeback_rpc_received_bytes")))
                    throw RepairError(Status::IntegrityError,"DIRECT_RECEIPT_PATH");
                if(reply.at("probes").size()!=required) throw RepairError(Status::IntegrityError,"DIRECT_PROBE_COUNT");
                for(std::size_t i=0;i<required;++i) {
                    const auto* h=candidates[i]; const auto& probe=reply.at("probes")[i];
                    const auto gets=h->role==ChunkRole::Data?members(*h).size():1;
                    if(rpc::number(selected[i].at("node_id"))!=h->node_id || probe.at("status")!="OK"
                        || rpc::number(probe.at("node_id"))!=h->node_id || probe.at("local")!=false
                        || rpc::number(probe.at("cache_metrics").at("get_calls"))!=gets
                        || rpc::number(probe.at("cache_metrics").at("get_payload_bytes"))!=coding.chunk_bytes)
                        throw RepairError(Status::IntegrityError,"DIRECT_HELPER_BINDING");
                }
            }
            if(pipeline) {
                if(reply.at("mode")!="PIPELINE" || rpc::number(reply.at("packet_bytes"))!=packet
                    || reply.at("pipeline_protocol")!=rpc::pipeline_protocol
                    || rpc::number(reply.at("packet_count"))!=(coding.chunk_bytes+packet-1)/packet
                    || !reply.at("stages").is_array() || reply.at("stages").size()!=required
                    || !reply.at("hops").is_array() || reply.at("hops").size()!=required
                    || rpc::number(reply.at("pipeline_helper_payload_bytes"))!=mathematical-coding.chunk_bytes
                    || rpc::number(reply.at("pipeline_total_payload_bytes"))!=mathematical
                    || rpc::number(reply.at("helper_payload_bytes"))!=mathematical)
                    throw RepairError(Status::IntegrityError,"PIPELINE_RECEIPT_LEDGER");
                std::uint64_t chain_sent=0,chain_received=0,gets=0;
                for(std::size_t i=0;i<required;++i) {
                    const auto& stage=reply.at("stages")[i]; const auto& hop=reply.at("hops")[i]; const auto* h=candidates[i];
                    const auto next=i+1==required?target.node_id:candidates[i+1]->node_id;
                    const auto expected_gets=h->role==ChunkRole::Data?members(*h).size():1;
                    if(rpc::number(selected[i].at("node_id"))!=h->node_id || rpc::number(stage.at("stage_index"))!=i
                        || rpc::number(stage.at("node_id"))!=h->node_id || rpc::number(stage.at("next_node_id"))!=next
                        || rpc::number(stage.at("coefficient"),255)!=plan.coefficients[i] || stage.at("source_sha256")!=hex_encode(*h->digest)
                        || rpc::number(stage.at("packets_sent"))!=rpc::number(result.at("packet_count"))
                        || rpc::number(stage.at("payload_sent_bytes"))!=coding.chunk_bytes
                        || rpc::number(stage.at("cache_metrics").at("get_calls"))!=expected_gets
                        || rpc::number(stage.at("cache_metrics").at("get_payload_bytes"))!=coding.chunk_bytes
                        || rpc::number(hop.at("stage_index"))!=i || rpc::number(hop.at("from_node_id"))!=h->node_id
                        || rpc::number(hop.at("to_node_id"))!=next || rpc::number(hop.at("payload_bytes"))!=coding.chunk_bytes
                        || rpc::number(hop.at("packet_count"))!=rpc::number(result.at("packet_count")))
                        throw RepairError(Status::IntegrityError,"PIPELINE_STAGE_BINDING");
                    chain_sent+=rpc::number(hop.at("rpc_sent_bytes")); chain_received+=rpc::number(hop.at("rpc_received_bytes")); gets+=expected_gets;
                }
                if(rpc::number(reply.at("pipeline_rpc_sent_bytes"))!=chain_sent || rpc::number(reply.at("pipeline_rpc_received_bytes"))!=chain_received
                    || rpc::number(reply.at("helper_get_calls"))!=gets) throw RepairError(Status::IntegrityError,"PIPELINE_RPC_LEDGER");
                if(!reply.at("prepare_hops").is_array() || reply.at("prepare_hops").size()!=required)
                    throw RepairError(Status::IntegrityError,"PIPELINE_PREPARE_COUNT");
                std::uint64_t prepared_sent=0,prepared_received=0;
                for(std::size_t i=0;i<required;++i) {
                    const auto& prepared=reply.at("prepare_hops")[i];
                    const auto destination=i+1==required?target.node_id:candidates[i+1]->node_id;
                    if(rpc::number(prepared.at("from_node_id"))!=decoder || rpc::number(prepared.at("to_node_id"))!=destination
                        || rpc::number(prepared.at("stage_index"))!=i+1 || !rpc::number(prepared.at("rpc_sent_bytes"))
                        || !rpc::number(prepared.at("rpc_received_bytes"))) throw RepairError(Status::IntegrityError,"PIPELINE_PREPARE_BINDING");
                    prepared_sent+=rpc::number(prepared.at("rpc_sent_bytes"));prepared_received+=rpc::number(prepared.at("rpc_received_bytes"));
                }
                if(prepared_sent!=rpc::number(reply.at("pipeline_prepare_rpc_sent_bytes"))
                    || prepared_received!=rpc::number(reply.at("pipeline_prepare_rpc_received_bytes")))
                    throw RepairError(Status::IntegrityError,"PIPELINE_PREPARE_LEDGER");
            }
            const auto& written=reply.at("writeback");
            if(!wire.set_complete_received_ns) throw RepairError(Status::IntegrityError,"SET_COMPLETION_MISSING");
            rpc::validate_set_complete(wire.set_complete,job.at("target"));
            if(wire.set_complete.at("clock_domain")!=written.at("timing").at("clock_domain")
                || wire.set_complete.at("write_completed_ns")!=written.at("timing").at("write_completed_ns"))
                throw RepairError(Status::IntegrityError,"SET_COMPLETION_TIME_MISMATCH");
            if(written.at("status")!="OK" || written.at("request_id")!=hex_encode(request.request_id)
                || rpc::number(written.at("node_id"))!=target.node_id || rpc::number(written.at("verified_objects"))!=target_objects.size()
                || written.at("slice_sha256")!=hex_encode(*target.digest) || rpc::number(written.at("offset_bytes"))
                || rpc::number(written.at("length_bytes"))!=coding.chunk_bytes) throw RepairError(Status::IntegrityError,"WRITEBACK_RECEIPT");
            result["status"]="OK"; result["writeback_verified"]=true; result["elapsed_us"]=elapsed(start);
        } catch(const std::exception& e) {
            const auto* specific=dynamic_cast<const RepairError*>(&e);
            result["status"]=specific?status_name(specific->status):"BACKEND_UNAVAILABLE"; result["error"]=e.what(); result["elapsed_us"]=elapsed(start);
        }
        save(run/"result.json",result);  return result.at("status")=="OK"?0:1;
    } catch(const std::exception& e) {
        const auto* specific=dynamic_cast<const RepairError*>(&e);
        result["status"]=specific?status_name(specific->status):"ERROR"; result["error"]=e.what();
        if(!run.empty()) save(run/"result.json",result);
         return 2;
    }
}



namespace {
Args parse_options(int argc,char** argv,int first) {
    Args args;
    for(int i=first;i<argc;i+=2) {
        if(i+1>=argc || !args.emplace(argv[i],argv[i+1]).second)
            throw ConfigError("Options require one value and may not repeat");
    }
    if(!args.count("--config") || !args.count("--workers"))
        throw ConfigError("--config and --workers are required");
    if(!args.count("--project-root")) args["--project-root"]=std::filesystem::current_path().string();
    return args;
}

Json brief(const Json& task,int code) {
    Json result{{"code",code}};
    for(const auto* key:{"status","error","request_id","stripe_id","target_node_id",
        "target_chunk_id","target_sha256","target_object_count","mode","axis","elapsed_us",
        "metadata_us","row_objects","column_objects","packet_bytes","length_bytes",
        "writeback_verified","timing","set_complete_event","plan_only","repair_plan",
        "selected_helpers","target_received_payload_bytes","total_worker_payload_bytes"})
        if(task.contains(key)) result[key]=task.at(key);
    return result;
}
}

int main(int argc,char** argv) {
    try {
        if(argc<2) throw ConfigError(
            "Usage: hrkv-repair <plan|repair|session> --config FILE --workers FILE "
            "[--stripe ID --row N --column N --axis ROW|COLUMN|BOTH --mode MODE] "
            "[--packet-bytes 16384] [--project-root DIR]");
        const std::string command=argv[1];
        if(command!="plan" && command!="repair" && command!="session")
            throw ConfigError("Expected plan, repair, or session");
        const auto args=parse_options(argc,argv,2);
        compact_output=!args.count("--output-dir");
        if(command=="session") {
            for(const auto& option:args)
                if(option.first!="--config" && option.first!="--workers" &&
                   option.first!="--project-root" && option.first!="--output-dir")
                    throw ConfigError("Session options may only configure metadata, workers, or output");
        }
        const auto loading=std::chrono::steady_clock::now();
        RepairSession session(args,loading);
        const auto snapshot_us=elapsed(loading);
        if(command!="session") {
            Json task;
            const auto code=repair_block(command,args,session,task);
            auto result=brief(task,code);
            result["metadata_load_us"]=snapshot_us;
            std::cout<<result.dump()<<std::endl;
            return code;
        }
        std::cout<<Json{{"event","READY"},{"metadata_source","LOCAL"},
            {"metadata_load_us",snapshot_us}}.dump()<<std::endl;
        std::string line;
        while(std::getline(std::cin,line)) {
            if(line=="QUIT") return 0;
            const auto request=Json::parse(line);
            if(!request.is_object()) throw ConfigError("Expected one JSON repair job");
            Args job=args;
            for(const auto& [key,value]:request.items()) {
                if(!value.is_string() || !job.emplace(key,value.get<std::string>()).second)
                    throw ConfigError("A repair job may not replace session options");
            }
            Json task;
            const auto code=repair_block("repair",job,session,task);
            auto result=brief(task,code);
            std::cout<<result.dump()<<std::endl;
        }
        return 0;
    } catch(const std::exception& error) {
        std::cout<<Json{{"status","ERROR"},{"error",error.what()}}.dump()<<std::endl;
        return 2;
    }
}
