// Included inside worker_cli.cpp. All repair inputs are actual local/peer GETs.
std::uint64_t worker_elapsed(Deadline start) {
    return std::chrono::duration_cast<std::chrono::microseconds>(std::chrono::steady_clock::now()-start).count();
}
Json execute_accumulate(const Json& j,const Config& c,NodeId node,MemcachedStore& cache,Deadline limit,Json& report,
                        const Bytes& accumulated,Bytes& output) {
    if(j.at("op")!="ACCUMULATE_INTERVAL" || !j.contains("coefficient") || !j.contains("accumulator_sha256"))
        throw ConfigError("Weighted interval fields");
    const auto coefficient=static_cast<std::uint8_t>(rpc::number(j.at("coefficient"),255));
    auto read=j; read.erase("coefficient"); read.erase("accumulator_sha256"); read["op"]="READ_INTERVAL";
    const auto context=validate_storage(read,c,node,false);
    if(accumulated.size()!=context.length || sha256(accumulated)!=rpc::digest(j.at("accumulator_sha256"))) throw ConfigError("Accumulator interval size/checksum");
    Bytes own; execute_storage(read,c,node,cache,limit,report,&own);
    output=hrkv_weighted_sum_views({1,coefficient},{&accumulated,&own});
    if(std::chrono::steady_clock::now()>=limit) throw std::runtime_error("WORKER_TIMEOUT");
    report["op"]="ACCUMULATE_INTERVAL"; report["coefficient"]=coefficient;
    report["accumulator_sha256"]=j.at("accumulator_sha256"); report["slice_sha256"]=hex_encode(sha256(output));
    return {{"rpc_version",1},{"request_id",j.at("request_id")},{"node_id",node},{"status","OK"},
        {"request_sha256",hex_encode(sha256(j.dump()))},{"offset_bytes",context.offset},{"length_bytes",context.length},
        {"slice_sha256",report.at("slice_sha256")},{"coefficient",coefficient}};
}
Json execute_repair(const Json& j,const Config& c,NodeId node,MemcachedStore& cache,const rpc::Settings& settings,
                    Deadline limit,Json& report,const rpc::Progress& progress={}) {
    const auto entered=rpc::now_ns();
    rpc::fields(j,{"rpc_version","op","request_id","dataset_id","decoder_node_id","axis","target","helpers","budget_ms","plan_sha256"});
    const bool direct=j.at("op")=="REPAIR_DIRECT";
    if((!direct && j.at("op")!="REPAIR_BLOCK") || rpc::number(j.at("rpc_version"))!=1 || rpc::number(j.at("decoder_node_id"))!=node
        || parse_id128(j.at("dataset_id").get<std::string>())!=c.dataset_id) throw ConfigError("Repair worker context");
    const auto id=parse_id128(j.at("request_id").get<std::string>()); const auto& coding=c.coding.parameters;
    const auto target_node=static_cast<NodeId>(rpc::number(j.at("target").at("node_id"),UINT32_MAX));
    const auto target=validate_storage(j.at("target"),c,target_node,false);
    const auto axis=j.at("axis")=="ROW"?RepairAxis::Row:RepairAxis::Column;
    if((j.at("axis")!="ROW" && j.at("axis")!="COLUMN") || ((target_node==node)!=direct) || target.role!=ChunkRole::Data
        || target.offset || target.length!=coding.chunk_bytes || target.request!=id
        || rpc::digest(j.at("plan_sha256"))!=rpc::plan_digest(j)) throw ConfigError("Repair plan mismatch");
    const auto budget=rpc::number(j.at("budget_ms"),max_repair_budget_ms); if(!budget) throw ConfigError("Repair budget");
    const auto deadline=std::min(limit,std::chrono::steady_clock::now()+std::chrono::milliseconds(budget));
    const auto& helpers=j.at("helpers"); const auto required=axis==RepairAxis::Row?coding.k1:coding.k2;
    if(!helpers.is_array() || helpers.size()>255 || helpers.size()<required || (direct && helpers.size()!=required)) throw ConfigError("Repair candidate count");
    std::vector<Json> candidates; std::set<NodeId> nodes; std::set<std::size_t> coordinates;
    for(const auto& descriptor:helpers) {
        const auto helper_node=static_cast<NodeId>(rpc::number(descriptor.at("node_id"),UINT32_MAX));
        const auto h=validate_storage(descriptor,c,helper_node,false);
        if(h.request!=id || h.stripe!=target.stripe || h.offset || h.length!=coding.chunk_bytes || helper_node==target_node
            || !nodes.insert(helper_node).second || !coordinates.insert(hrkv_block_index(coding,h.coordinate)).second
            || (axis==RepairAxis::Row?h.coordinate.row!=target.coordinate.row:h.coordinate.column!=target.coordinate.column))
            throw ConfigError("Repair helper binding");
        candidates.push_back(descriptor);
    }
    // Reserve a first-batch slot for a chosen local helper. Its GETs run alongside
    // peer requests; never make a recursive RPC to this single-threaded server.
    std::stable_sort(candidates.begin(),candidates.end(),[&](const auto& a,const auto& b){
        return (rpc::number(a.at("node_id"))==node)>(rpc::number(b.at("node_id"))==node); });
    Json result={{"rpc_version",1},{"request_id",hex_encode(id)},{"node_id",node},{"decoder_node_id",node},
        {"status","BACKEND_UNAVAILABLE"},{"request_sha256",hex_encode(sha256(j.dump()))},{"plan_sha256",j.at("plan_sha256")},
        {"target_node_id",target_node},{"target",rpc::coordinate_json(target.coordinate)},
        {"target_sha256",hex_encode(target.expected)},{"axis",j.at("axis")},{"probes",Json::array()},
        {"helper_payload_bytes",0},{"helper_get_calls",0},{"helper_cache_socket_sent_bytes",0},{"helper_cache_socket_received_bytes",0},
        {"helper_rpc_sent_bytes",0},{"helper_rpc_received_bytes",0},{"remote_helper_payload_bytes",0},
        {"local_input_bytes",0},{"mathematical_input_bytes",0},{"worker_slice_bytes",0},
        {"writeback_payload_bytes",0},{"writeback_rpc_sent_bytes",0},{"writeback_rpc_received_bytes",0}};
    result["helper_fetch_concurrent"]=true;
    if(direct) result["mode"]="DIRECT";
    report["request_id"]=hex_encode(id); report["op"]=j.at("op"); report["peer_events"]=Json::array();
    auto add=[&](const char* field,std::uint64_t value){ result[field]=result.at(field).get<std::uint64_t>()+value; };
    std::vector<HelperSlice> inputs; std::vector<NodeId> chosen_nodes;
    const auto started=std::chrono::steady_clock::now();
    Json timing={{"clock_domain",rpc::clock_domain()},{"entered_ns",entered},{"helpers_started_ns",rpc::now_ns()}};
    try {
        struct Fetch { Json message,reply,probe; std::optional<HelperSlice> input; NodeId node{}; Json local_report; };
        auto fetch=[&](Json message) {
            if(std::chrono::steady_clock::now()>=deadline) throw std::runtime_error("WORKER_TIMEOUT");
            const auto helper_node=static_cast<NodeId>(rpc::number(message.at("node_id"))); const bool local=helper_node==node;
            const auto remaining=std::chrono::duration_cast<std::chrono::milliseconds>(deadline-std::chrono::steady_clock::now()).count();
            if(remaining<=0) throw std::runtime_error("WORKER_TIMEOUT");
            message["budget_ms"]=static_cast<std::uint64_t>(std::min<std::int64_t>(remaining,settings.rpc_timeout_ms));
            rpc::WireMetrics wire; Json reply,local_report; Bytes value;
            Json probe={{"coordinate",message.at("coordinate")},{"node_id",helper_node},{"role",message.at("role")},{"local",local}};
            const auto fetching=std::chrono::steady_clock::now();
            // Only the local-input task owns this single-threaded cache client.
            // Remote tasks must not even read its counters while GETs mutate them.
            const auto before=local?cache.metrics():CacheMetrics{};
            try {
                if(local) reply=execute_storage(message,c,node,cache,deadline,local_report,&value);
                else reply=rpc::call(settings.endpoints.at(helper_node),message,
                    std::min(deadline,fetching+std::chrono::milliseconds(settings.rpc_timeout_ms)),wire,&value);
                if(local) reply["cache_metrics"]=metrics(before,cache.metrics());
                if(reply.at("request_sha256")!=hex_encode(sha256(message.dump()))) throw ConfigError("Peer reply binding");
                probe["status"]=reply.at("status");
                if(reply.at("status")=="OK") {
                    const auto expected=rpc::digest(message.at("block_sha256"));
                    if(reply.at("rpc_version")!=1 || reply.at("request_id")!=hex_encode(id) || rpc::number(reply.at("node_id"))!=helper_node
                        || rpc::number(reply.at("offset_bytes")) || rpc::number(reply.at("length_bytes"))!=coding.chunk_bytes
                        || value.size()!=coding.chunk_bytes || sha256(value)!=expected || rpc::digest(reply.at("slice_sha256"))!=expected)
                        throw ConfigError("Peer helper checksum/context");
                    probe["slice_sha256"]=hex_encode(expected);
                }
            } catch(const std::exception& e) {
                probe["status"]="UNAVAILABLE"; probe["error"]=e.what();
                if(local) reply["cache_metrics"]=metrics(before,cache.metrics());
            }
            if(reply.contains("cache_metrics")) probe["cache_metrics"]=reply.at("cache_metrics");
            probe["rpc_sent_bytes"]=wire.sent; probe["rpc_received_bytes"]=wire.received; probe["elapsed_us"]=worker_elapsed(fetching);
            if(!local) probe["response_frame"]=rpc::frame_json(wire.received_frame);
            probe["start_us"]=std::chrono::duration_cast<std::chrono::microseconds>(fetching-started).count();
            probe["end_us"]=worker_elapsed(started);
            Fetch outcome{message,reply,probe,std::nullopt,helper_node,std::move(local_report)};
            if(probe.at("status")=="OK") outcome.input=HelperSlice{rpc::coordinate(message.at("coordinate")),1,0,std::move(value)};
            return outcome;
        };
        auto collect=[&](Fetch f) {
            // Move the aggregate's own GET diagnostics into its local journal
            // after joining the reader. They never travel in the peer reply.
            if(f.node==node && f.local_report.contains("items"))
                for(const auto* key:{"items","item_counts","item_count","items_truncated"}) report[key]=std::move(f.local_report[key]);
            add("helper_rpc_sent_bytes",rpc::number(f.probe.at("rpc_sent_bytes"))); add("helper_rpc_received_bytes",rpc::number(f.probe.at("rpc_received_bytes")));
            if(f.probe.contains("cache_metrics")) {
                const auto& m=f.probe.at("cache_metrics");
                add("helper_payload_bytes",rpc::number(m.at("get_payload_bytes"))); add("helper_get_calls",rpc::number(m.at("get_calls")));
                add("helper_cache_socket_sent_bytes",rpc::number(m.at("socket_sent_bytes"))); add("helper_cache_socket_received_bytes",rpc::number(m.at("socket_received_bytes")));
            }
            if(f.input) {
                add("worker_slice_bytes",f.input->value.size()); add(f.node==node?"local_input_bytes":"remote_helper_payload_bytes",f.input->value.size());
                inputs.push_back(std::move(*f.input)); chosen_nodes.push_back(f.node);
            }
            result["probes"].push_back(f.probe);
            report["peer_events"].push_back({{"phase","HELPER"},{"request",f.message},{"response",rpc::without_payload(f.reply)},{"probe",f.probe}});
        };
        std::size_t next=0;
        while(inputs.size()<required && next<candidates.size()) {
            // Launch only the still-needed inputs, including a local contribution
            // when present. Join in plan order for deterministic helper selection.
            // Failed candidates are replaced in a later batch, avoiding unused
            // speculative GETs and transfers when more than k candidates exist.
            const auto count=std::min<std::size_t>(required-inputs.size(),candidates.size()-next);
            std::vector<std::future<Fetch>> pending;
            pending.reserve(count);
            for(std::size_t i=0;i<count;++i) pending.push_back(std::async(std::launch::async,fetch,candidates[next++]));
            for(auto& task:pending) collect(task.get());
        }
        result["helper_us"]=worker_elapsed(started);
        timing["helpers_completed_ns"]=rpc::now_ns();
        if(inputs.size()!=required) throw std::runtime_error("INSUFFICIENT_HELPERS");
        const auto decoding=std::chrono::steady_clock::now(); JerasureCodec codec;
        std::vector<BlockCoordinate> coords; for(const auto& input:inputs) coords.push_back(input.coordinate);
        const auto plan=codec.plan_decode(coding,1,axis,target.coordinate,0,coding.chunk_bytes,coords);
        std::vector<const Bytes*> values; for(const auto& input:inputs) values.push_back(&input.value);
        const auto gf_started=rpc::now_ns();
        auto block=hrkv_weighted_sum_views(plan.coefficients,values);
        timing["gf_compute_ns"]=rpc::now_ns()-gf_started;
        // WRITE_BLOCK validates the full block and every member before any SET.
        // Do not repeat that same validation here (including the local path).
        timing["content_check_ns"]=0; timing["decode_completed_ns"]=rpc::now_ns();
        result["decode_us"]=worker_elapsed(decoding); result["mathematical_input_bytes"]=inputs.size()*coding.chunk_bytes;
        result["selected_helpers"]=Json::array();
        for(std::size_t i=0;i<inputs.size();++i) result["selected_helpers"].push_back({{"coordinate",rpc::coordinate_json(inputs[i].coordinate)},
            {"node_id",chosen_nodes[i]},{"role",rpc::role_name(hrkv_block_role(coding,inputs[i].coordinate))},
            {"coefficient",plan.coefficients[i]},{"local",chosen_nodes[i]==node},{"slice_sha256",hex_encode(sha256(inputs[i].value))}});
        const auto writing=std::chrono::steady_clock::now();
        const auto remaining=std::chrono::duration_cast<std::chrono::milliseconds>(deadline-writing).count();
        if(remaining<=0) throw std::runtime_error("WORKER_TIMEOUT");
        auto message=j.at("target"); message["op"]="WRITE_BLOCK";
        message["budget_ms"]=static_cast<std::uint64_t>(std::min<std::int64_t>(remaining,settings.rpc_timeout_ms));
        rpc::WireMetrics wire; Json reply;
        try {
            if(direct) {
                const auto before=cache.metrics(); Json local;
                reply=execute_storage(message,c,node,cache,deadline,local,nullptr,&block,progress);
                reply["cache_metrics"]=metrics(before,cache.metrics());
                for(const auto* key:{"items","item_counts","item_count","items_truncated"}) report[key]=local.at(key);
            } else reply=rpc::call(settings.endpoints.at(target_node),message,
                std::min(deadline,writing+std::chrono::milliseconds(settings.rpc_timeout_ms)),wire,nullptr,&block,progress);
        }
        catch(...) {
            result["writeback_rpc_sent_bytes"]=wire.sent; result["writeback_rpc_received_bytes"]=wire.received;
            report["peer_events"].push_back({{"phase","WRITEBACK"},{"request",rpc::without_payload(message)},
                {"status","UNAVAILABLE"},{"rpc_sent_bytes",wire.sent},{"rpc_received_bytes",wire.received}}); throw;
        }
        result["writeback_rpc_sent_bytes"]=wire.sent; result["writeback_rpc_received_bytes"]=wire.received;
        if(!direct) timing["writeback_send_frame"]=rpc::frame_json(wire.sent_frame);
        result["writeback_payload_bytes"]=direct?0:coding.chunk_bytes; result["writeback"]=rpc::without_payload(reply);
        result["writeback_local"]=direct; result["restored_bytes"]=coding.chunk_bytes;
        result["target_received_payload_bytes"]=direct?inputs.size()*coding.chunk_bytes:coding.chunk_bytes;
        result["total_worker_payload_bytes"]=result.at("remote_helper_payload_bytes").get<std::uint64_t>()+(direct?0:coding.chunk_bytes);
        report["peer_events"].push_back({{"phase","WRITEBACK"},{"request",rpc::without_payload(message)},
            {"response",rpc::without_payload(reply)},{"rpc_sent_bytes",wire.sent},{"rpc_received_bytes",wire.received}});
        if(reply.at("status")!="OK" || reply.at("request_sha256")!=hex_encode(sha256(message.dump())) || reply.at("rpc_version")!=1
            || reply.at("request_id")!=hex_encode(id) || rpc::number(reply.at("node_id"))!=target_node
            || rpc::number(reply.at("verified_objects"))!=target.extents.size() || rpc::digest(reply.at("slice_sha256"))!=target.expected
            || rpc::number(reply.at("offset_bytes")) || rpc::number(reply.at("length_bytes"))!=coding.chunk_bytes)
            throw std::runtime_error("WRITEBACK_FAILED");
        result["writeback_us"]=worker_elapsed(writing);
        if(std::chrono::steady_clock::now()>=deadline) throw std::runtime_error("WORKER_TIMEOUT");
        result["status"]="OK";
    } catch(const std::exception& e) { result["error"]=e.what(); }
    result["execution_us"]=worker_elapsed(started);
    timing["completed_ns"]=rpc::now_ns(); result["timing"]=timing;
    // No input or reconstructed byte vector crosses the Coordinator connection.
    return result;
}
