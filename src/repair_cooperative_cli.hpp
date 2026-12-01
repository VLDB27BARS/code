// Repair descriptors and completion validation use the preloaded metadata snapshot.
template<class Envelope> Json cooperative_job(const Config& c,RepairRequest& request,const EncodingStripe& stripe,
    const EncodingBlock& target,const rpc::Settings& settings,const std::map<std::string,std::string>& args,Envelope envelope) {
    const auto& coding=c.coding.parameters;
    const auto row_objects=args.count("--row-objects")?argument_number(args.at("--row-objects")):(coding.chunk_bytes/c.grouping.value_bytes)/2;
    const auto column_objects=args.count("--column-objects")?argument_number(args.at("--column-objects")):coding.chunk_bytes/c.grouping.value_bytes-row_objects;
    if((std::uint64_t(row_objects)+column_objects)*c.grouping.value_bytes!=coding.chunk_bytes)
        throw ConfigError("Row/column object counts must be nonnegative and cover exactly one block");
    const auto packet=args.count("--packet-bytes")?argument_number(args.at("--packet-bytes")):std::min<std::uint64_t>(16384,coding.chunk_bytes);
    if(!packet || packet>coding.chunk_bytes) throw ConfigError("Cooperative packet bytes in 1..chunk_bytes");
    request.decoder_node=target.node_id;
    Json job={{"rpc_version",1},{"op","REPAIR_COOPERATIVE"},{"request_id",hex_encode(request.request_id)},
        {"dataset_id",hex_encode(c.dataset_id)},{"decoder_node_id",target.node_id},{"axis","BOTH"},
        {"target",envelope(target,"READ_INTERVAL")},{"branches",Json::array()},
        {"packet_bytes",packet},{"budget_ms",settings.repair_timeout_ms},{"plan_sha256",""},
        {"cooperative_protocol",rpc::cooperative_protocol}};
    if(request.dual_pipeline) {
        job["op"]="REPAIR_DUAL_PIPELINE";job.erase("cooperative_protocol");job["dual_pipeline_protocol"]=rpc::dual_pipeline_protocol;
    }
    std::uint32_t offset=0;
    for(std::size_t index=0;index<2;++index) {
        const auto axis=index==0?RepairAxis::Row:RepairAxis::Column; const auto required=index==0?coding.k1:coding.k2;
        const auto length=(index==0?row_objects:column_objects)*c.grouping.value_bytes;
        if(!length) {
            job["branches"].push_back({{"axis",index==0?"ROW":"COLUMN"},{"offset_bytes",offset},
                {"length_bytes",length},{"decoder_node_id",nullptr},{"helpers",Json::array()},{"coefficients",Json::array()}});
            continue;
        }
        if((length+packet-1)/packet>max_pipeline_packets) throw ConfigError("Cooperative packet count exceeds 262144");
        const std::string helper_argument=index==0?"--row-helper-nodes":"--column-helper-nodes";
        const std::string decoder_argument=index==0?"--row-decoder-node":"--column-decoder-node";
        std::vector<const EncodingBlock*> available,chosen;
        for(const auto& block:stripe.blocks) if(block.node_id!=target.node_id &&
            (index==0?block.coordinate.row==target.coordinate.row:block.coordinate.column==target.coordinate.column)) available.push_back(&block);
        if(args.count(helper_argument)) {
            const auto& list=args.at(helper_argument); std::size_t begin=0; std::set<NodeId> unique;
            while(begin<list.size()) {
                const auto end=list.find(',',begin); const auto node=argument_number(list.substr(begin,end==std::string::npos?end:end-begin));
                const auto found=std::find_if(available.begin(),available.end(),[&](const auto* b){return b->node_id==node;});
                if(found==available.end() || !unique.insert(node).second) throw ConfigError("Cooperative helpers must be distinct same-axis survivors");
                chosen.push_back(*found); if(end==std::string::npos) break; begin=end+1;
                if(begin==list.size()) throw ConfigError("Empty cooperative helper ID");
            }
        } else if(available.size()>=required) chosen.assign(available.begin(),available.begin()+required);
        if(chosen.size()!=required) throw ConfigError("Cooperative path requires exactly k helpers including its decoder");
        const auto decoder=args.count(decoder_argument)?argument_number(args.at(decoder_argument)):chosen.front()->node_id;
        if(!std::any_of(chosen.begin(),chosen.end(),[&](const auto* b){return b->node_id==decoder;})) throw ConfigError("Cooperative decoder must be a selected helper");
        if(request.dual_pipeline) {
            const auto first=std::find_if(chosen.begin(),chosen.end(),[&](const auto* b){return b->node_id==decoder;});
            std::rotate(chosen.begin(),first,first+1);
        }
        Json branch={{"axis",index==0?"ROW":"COLUMN"},{"offset_bytes",offset},{"length_bytes",length},{"decoder_node_id",decoder},{"helpers",Json::array()}};
        std::vector<BlockCoordinate> coordinates;
        for(const auto* helper:chosen) {
            Json descriptor=envelope(*helper,"READ_INTERVAL"); descriptor["offset_bytes"]=offset; descriptor["length_bytes"]=length;
            // A source needs metadata only for the objects it actually reads.
            // Bind that exact interval in the common manifest; no unrelated
            // object records are forwarded through either aggregation level.
            if(descriptor.at("role")=="DATA") {
                const auto& members=descriptor.at("members"); const auto first=offset/c.grouping.value_bytes;
                const auto count=length/c.grouping.value_bytes;
                if(members.is_object() && members.at("format")=="fixed-v1") {
                    const auto full=base64_decode(members.at("records_b64").get<std::string>());
                    if(full.size()!=coding.chunk_bytes/c.grouping.value_bytes*64 || first+count>full.size()/64) throw ConfigError("Cooperative member interval");
                    Bytes selected(full.begin()+first*64,full.begin()+(first+count)*64);
                    descriptor["members"]={{"format","fixed-interval-v1"},{"count",count},{"records_b64",base64_encode(selected)}};
                }
            }
            branch["helpers"].push_back(std::move(descriptor)); coordinates.push_back(helper->coordinate);
        }
        branch["coefficients"]=JerasureCodec{}.plan_decode(coding,1,axis,target.coordinate,offset,length,coordinates).coefficients;
        job["branches"].push_back(std::move(branch)); offset+=length;
    }
    return job;
}
void cooperative_receipt(const Json& reply,const Json& job,const Config& c,const EncodingBlock& target,std::size_t object_count) {
    if(reply.at("cooperative_protocol")!=rpc::cooperative_protocol
        || reply.at("mode")!="COOPERATIVE" || reply.at("axis")!="BOTH" || reply.at("status")!="OK" || reply.at("rpc_version")!=1
        || reply.at("request_id")!=job.at("request_id") || reply.at("plan_sha256")!=job.at("plan_sha256")
        || rpc::number(reply.at("decoder_node_id"))!=target.node_id || rpc::number(reply.at("node_id"))!=target.node_id
        || rpc::number(reply.at("target_node_id"))!=target.node_id || reply.at("target")!=job.at("target").at("coordinate")
        || reply.at("target_sha256")!=hex_encode(*target.digest) || reply.at("streaming")!=true
        || reply.at("axes_concurrent")!=(rpc::number(job.at("branches")[0].at("length_bytes"))>0 &&
                                       rpc::number(job.at("branches")[1].at("length_bytes"))>0)
        || !reply.at("branches").is_array() || reply.at("branches").size()!=2) throw RepairError(Status::IntegrityError,"COOPERATIVE_RECEIPT_CONTEXT");
    std::uint64_t total=0;
    for(std::size_t index=0;index<2;++index) {
        const auto& plan=job.at("branches")[index]; const auto& branch=reply.at("branches")[index];
        const auto length=rpc::number(plan.at("length_bytes")),packet=rpc::number(job.at("packet_bytes"));
        if(!length) {
            if(branch.at("axis")!=plan.at("axis") || branch.at("status")!="SKIPPED" || !branch.at("decoder_node_id").is_null()
                || branch.at("offset_bytes")!=plan.at("offset_bytes") || rpc::number(branch.at("length_bytes"))
                || rpc::number(branch.at("packet_count")) || !branch.at("selected_helpers").is_array() || !branch.at("selected_helpers").empty()
                || rpc::number(branch.at("target_rpc_sent_bytes")) || rpc::number(branch.at("target_rpc_received_bytes")))
                throw RepairError(Status::IntegrityError,"COOPERATIVE_SKIPPED_BRANCH");
            continue;
        }
        if(branch.at("axis")!=plan.at("axis") || branch.at("decoder_node_id")!=plan.at("decoder_node_id")
            || branch.at("offset_bytes")!=plan.at("offset_bytes") || branch.at("length_bytes")!=plan.at("length_bytes")
            || branch.at("status")!="OK" || rpc::number(branch.at("packet_count"))!=(length+packet-1)/packet
            || !branch.at("selected_helpers").is_array() || branch.at("selected_helpers").size()!=plan.at("helpers").size())
            throw RepairError(Status::IntegrityError,"COOPERATIVE_BRANCH_CONTEXT");
        for(std::size_t i=0;i<plan.at("helpers").size();++i) {
            const auto& descriptor=plan.at("helpers")[i]; const auto& helper=branch.at("selected_helpers")[i]; const auto& read=helper.at("read");
            const bool data=descriptor.at("role")=="DATA";
            if(helper.at("node_id")!=descriptor.at("node_id") || helper.at("coordinate")!=descriptor.at("coordinate")
                || helper.at("coefficient")!=plan.at("coefficients")[i] || helper.at("local")!=(helper.at("node_id")==plan.at("decoder_node_id"))
                || read.at("status")!="OK" || read.at("request_id")!=job.at("request_id") || read.at("node_id")!=helper.at("node_id")
                || read.at("request_sha256")!=hex_encode(sha256(descriptor.dump()))
                || read.at("offset_bytes")!=plan.at("offset_bytes") || read.at("length_bytes")!=plan.at("length_bytes")
                || rpc::number(read.at("cache_metrics").at("get_calls"))!=(data?length/c.grouping.value_bytes:1)
                || rpc::number(read.at("cache_metrics").at("get_payload_bytes"))!=(data?length:c.coding.parameters.chunk_bytes))
                throw RepairError(Status::IntegrityError,"COOPERATIVE_HELPER_BINDING");
        }
        total+=length*plan.at("helpers").size();
    }
    const auto& write=reply.at("writeback");
    if(rpc::number(reply.at("total_worker_payload_bytes"))!=total || rpc::number(reply.at("target_received_payload_bytes"))!=c.coding.parameters.chunk_bytes
        || write.at("status")!="OK" || write.at("request_id")!=job.at("request_id") || rpc::number(write.at("node_id"))!=target.node_id
        || rpc::number(write.at("verified_objects"))!=object_count || write.at("slice_sha256")!=hex_encode(*target.digest)
        || rpc::number(write.at("offset_bytes")) || rpc::number(write.at("length_bytes"))!=c.coding.parameters.chunk_bytes)
        throw RepairError(Status::IntegrityError,"COOPERATIVE_WRITEBACK");
}
void perform_cooperative(Json& result,Json job,RepairRequest& request,const Config& c,const rpc::Settings& settings,
    const EncodingBlock& target,const std::vector<ObjectIndex>& objects,Deadline start,Deadline deadline,
    const std::filesystem::path& run,const std::string& command) {
    request.execution_digest=rpc::plan_digest(job); job["plan_sha256"]=hex_encode(*request.execution_digest);
    if(job.dump().size()>rpc::frame_limit) throw ConfigError("Cooperative descriptor exceeds RPC frame limit");
    result["stage"]="repair"; result["decoder_node_id"]=target.node_id; result["plan_sha256"]=job.at("plan_sha256");
    result["packet_bytes"]=job.at("packet_bytes"); result["row_objects"]=rpc::number(job.at("branches")[0].at("length_bytes"))/c.grouping.value_bytes;
    result["column_objects"]=rpc::number(job.at("branches")[1].at("length_bytes"))/c.grouping.value_bytes;
    save(run/"target.json",job.at("target")); save(run/"plan.json",job);
    if(command=="plan") {
        result["status"]="OK"; result["plan_only"]=true; result["repair_plan"]=job; result["target_metadata"]=job.at("target"); return;
    }
    try {
        const auto remaining=std::chrono::duration_cast<std::chrono::milliseconds>(deadline-std::chrono::steady_clock::now()).count();
        if(remaining<=0) throw std::runtime_error("COOPERATIVE_TIMEOUT");
        job["budget_ms"]=static_cast<std::uint64_t>(remaining);
        Json timing={{"clock_domain",rpc::clock_domain()},{"repair_started_ns",rpc::now_ns()}}; result["timing"]=timing;
        rpc::WireMetrics wire; Json reply;
        try {
            reply=request.dual_pipeline?call_registered_pipeline(job,settings,settings.endpoints.at(target.node_id),deadline,wire,result["membership"])
                :rpc::call(settings.endpoints.at(target.node_id),job,deadline,wire);
        }
        catch(...) {
            result["control_rpc_sent_bytes"]=wire.sent; result["control_rpc_received_bytes"]=wire.received;
            save(run/"worker-events.json",Json{{"phase","CONTROL"},{"request",job},{"status","UNAVAILABLE"},{"rpc_sent_bytes",wire.sent},{"rpc_received_bytes",wire.received}});
            throw;
        }
        timing["reply_received_ns"]=rpc::now_ns();
        timing["completion_protocol"]=rpc::completion_protocol;
        timing["set_complete_received_ns"]=wire.set_complete_received_ns;
        result["set_complete_event"]=wire.set_complete; result["timing"]=timing;
        result["control_rpc_sent_bytes"]=wire.sent; result["control_rpc_received_bytes"]=wire.received;
        save(run/"worker-events.json",Json{{"phase","CONTROL"},{"request",job},{"response",reply},{"rpc_sent_bytes",wire.sent},{"rpc_received_bytes",wire.received}});
        if(reply!=rpc::without_payload(reply)) throw RepairError(Status::IntegrityError,"COOPERATIVE_COORDINATOR_PAYLOAD");
        if(reply.at("status")!="OK") throw RepairError(Status::BackendUnavailable,request.dual_pipeline?"DUAL_PIPELINE_WORKER_FAILED":"COOPERATIVE_WORKER_FAILED");
        if(reply.at("request_sha256")!=hex_encode(sha256(job.dump()))) throw RepairError(Status::IntegrityError,"COOPERATIVE_REPLY_BINDING");
        if(request.dual_pipeline) dual_pipeline_receipt(reply,job,c,target,objects.size());
        else cooperative_receipt(reply,job,c,target,objects.size());
        result["completed_receipt"]=reply;
        if(!wire.set_complete_received_ns) throw RepairError(Status::IntegrityError,"SET_COMPLETION_MISSING");
        rpc::validate_set_complete(wire.set_complete,job.at("target"));
        if(wire.set_complete.at("clock_domain")!=reply.at("writeback").at("timing").at("clock_domain")
            || wire.set_complete.at("write_completed_ns")!=reply.at("writeback").at("timing").at("write_completed_ns"))
            throw RepairError(Status::IntegrityError,"SET_COMPLETION_TIME_MISMATCH");
        result["total_worker_payload_bytes"]=reply.at("total_worker_payload_bytes"); result["branches"]=reply.at("branches");
        result["writeback"]=reply.at("writeback"); result["streaming"]=true; result["axes_concurrent"]=reply.at("axes_concurrent");
        if(request.dual_pipeline) result["dual_pipeline_protocol"]=rpc::dual_pipeline_protocol;
        std::uint64_t gets=0,cache_bytes=0,cache_sent=0,cache_received=0,local=0,helper_sent=0,helper_received=0,return_sent=0,return_received=0;
        for(const auto& branch:reply.at("branches")) {
            if(request.dual_pipeline) {
                if(branch.at("status")=="SKIPPED") continue;
                for(const auto& stage:branch.at("stages")) {
                    const auto& m=stage.at("cache_metrics");gets+=rpc::number(m.at("get_calls"));cache_bytes+=rpc::number(m.at("get_payload_bytes"));
                    cache_sent+=rpc::number(m.at("socket_sent_bytes"));cache_received+=rpc::number(m.at("socket_received_bytes"));
                }
                local+=rpc::number(branch.at("length_bytes"));
                helper_sent+=rpc::number(branch.at("pipeline_rpc_sent_bytes"))+rpc::number(branch.at("pipeline_prepare_rpc_sent_bytes"))
                    +rpc::number(branch.at("target_control_rpc_sent_bytes"));
                helper_received+=rpc::number(branch.at("pipeline_rpc_received_bytes"))+rpc::number(branch.at("pipeline_prepare_rpc_received_bytes"))
                    +rpc::number(branch.at("target_control_rpc_received_bytes"));
                continue;
            }
            return_sent+=rpc::number(branch.at("target_rpc_received_bytes")); return_received+=rpc::number(branch.at("target_rpc_sent_bytes"));
            for(const auto& helper:branch.at("selected_helpers")) {
                const auto& metrics=helper.at("read").at("cache_metrics"); gets+=rpc::number(metrics.at("get_calls"));
                cache_bytes+=rpc::number(metrics.at("get_payload_bytes")); cache_sent+=rpc::number(metrics.at("socket_sent_bytes")); cache_received+=rpc::number(metrics.at("socket_received_bytes"));
                helper_sent+=rpc::number(helper.at("rpc_sent_bytes"));helper_received+=rpc::number(helper.at("rpc_received_bytes"));
                if(helper.at("local")==true) local+=rpc::number(branch.at("length_bytes"));
            }
        }
        result["helper_get_calls"]=gets;result["helper_payload_bytes"]=cache_bytes;
        result["helper_cache_socket_sent_bytes"]=cache_sent;result["helper_cache_socket_received_bytes"]=cache_received;
        result["mathematical_input_bytes"]=reply.at("total_worker_payload_bytes");result["worker_slice_bytes"]=reply.at("total_worker_payload_bytes");
        result["local_input_bytes"]=local;result["remote_helper_payload_bytes"]=rpc::number(reply.at("total_worker_payload_bytes"))-local;
        result["helper_rpc_sent_bytes"]=helper_sent;result["helper_rpc_received_bytes"]=helper_received;
        result["writeback_payload_bytes"]=c.coding.parameters.chunk_bytes;
        result["writeback_rpc_sent_bytes"]=return_sent;result["writeback_rpc_received_bytes"]=return_received;
        result["status"]="OK"; result["writeback_verified"]=true;
    } catch(const std::exception& error) {
        const auto* specific=dynamic_cast<const RepairError*>(&error);
        result["status"]=specific?status_name(specific->status):"BACKEND_UNAVAILABLE"; result["error"]=error.what();
    }
    result["elapsed_us"]=elapsed(start);
}
