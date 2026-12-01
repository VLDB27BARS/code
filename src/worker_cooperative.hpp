// Included by worker_cli.cpp. Two independent aggregate streams restore one
// immutable DATA block. Only the target writes after both verified ENDs.
struct CoopBranch {
    RepairAxis axis{}; NodeId decoder{}; std::uint32_t offset{},length{},packets{};
    std::vector<StorageContext> helpers; std::vector<std::uint8_t> coefficients;
};
struct CoopContext {
    StorageContext target; NodeId target_node{}; std::uint32_t packet{};
    std::vector<CoopBranch> branches;
};
std::vector<std::uint8_t> cooperative_coefficients(const CodingParameters& coding,RepairAxis axis,BlockCoordinate target,
    std::uint64_t offset,std::uint64_t length,const std::vector<BlockCoordinate>& helpers) {
    // Coefficients depend on the immutable code profile and ordered positions,
    // not the stripe ID or byte interval. Bounds/ownership are still checked
    // for every request before this cache is consulted.
    std::vector<std::uint64_t> key={coding.k1,coding.m1,coding.k2,coding.m2,coding.chunk_bytes,static_cast<std::uint64_t>(coding.layout),
        axis==RepairAxis::Row?1U:0U,target.row,target.column};
    for(const auto& helper:helpers) { key.push_back(helper.row); key.push_back(helper.column); }
    static std::mutex mutex;
    static std::map<std::vector<std::uint64_t>,std::vector<std::uint8_t>> cache;
    { std::lock_guard<std::mutex> held(mutex); const auto found=cache.find(key); if(found!=cache.end()) return found->second; }
    auto coefficients=JerasureCodec{}.plan_decode(coding,1,axis,target,offset,length,helpers).coefficients;
    { std::lock_guard<std::mutex> held(mutex); if(cache.size()>=128) cache.erase(cache.begin()); cache[key]=coefficients; }
    return coefficients;
}
CoopContext validate_cooperative(const Json& job,const Config& c,std::optional<NodeId> owner={},bool digest_checked=false) {
    const bool dual=job.value("dual_pipeline_protocol",std::string())==rpc::dual_pipeline_protocol;
    if(dual) {
        rpc::fields(job,{"rpc_version","op","request_id","dataset_id","decoder_node_id","axis","target","branches","packet_bytes","budget_ms","plan_sha256","dual_pipeline_protocol"});
    } else if(job.contains("cooperative_protocol")) {
        rpc::fields(job,{"rpc_version","op","request_id","dataset_id","decoder_node_id","axis","target","branches","packet_bytes","budget_ms","plan_sha256","cooperative_protocol"});
        if(job.at("cooperative_protocol")!=rpc::cooperative_protocol && job.at("cooperative_protocol")!="scoped-stream-v2"
            && job.at("cooperative_protocol")!="scoped-stream-v1")
            throw ConfigError("Cooperative protocol");
    } else {
        rpc::fields(job,{"rpc_version","op","request_id","dataset_id","decoder_node_id","axis","target","branches","packet_bytes","budget_ms","plan_sha256"});
        if(owner) throw ConfigError("Scoped cooperative protocol required");
    }
    if(job.at("op")!=(dual?"REPAIR_DUAL_PIPELINE":"REPAIR_COOPERATIVE") || rpc::number(job.at("rpc_version"))!=1 || job.at("axis")!="BOTH"
        || parse_id128(job.at("dataset_id").get<std::string>())!=c.dataset_id
        || (!digest_checked && rpc::digest(job.at("plan_sha256"))!=rpc::plan_digest(job))
        || !rpc::number(job.at("budget_ms"),max_repair_budget_ms)) throw ConfigError("Cooperative plan context");
    CoopContext p; const auto& coding=c.coding.parameters;
    p.target_node=rpc::number(job.at("target").at("node_id"),UINT32_MAX);
    p.target=validate_storage(job.at("target"),c,p.target_node,false,owner && *owner!=p.target_node);
    p.packet=rpc::number(job.at("packet_bytes"),coding.chunk_bytes);
    if(!p.packet || p.target.role!=ChunkRole::Data || p.target.offset || p.target.length!=coding.chunk_bytes
        || p.target.request!=parse_id128(job.at("request_id").get<std::string>())
        || rpc::number(job.at("decoder_node_id"))!=p.target_node || !job.at("branches").is_array()
        || job.at("branches").size()!=2) throw ConfigError("Cooperative target");
    std::uint32_t covered=0; std::set<NodeId> all_nodes;
    for(std::size_t index=0;index<2;++index) {
        const auto& j=job.at("branches")[index];
        rpc::fields(j,{"axis","offset_bytes","length_bytes","decoder_node_id","helpers","coefficients"});
        CoopBranch b; b.axis=index==0?RepairAxis::Row:RepairAxis::Column;
        b.offset=rpc::number(j.at("offset_bytes"),coding.chunk_bytes); b.length=rpc::number(j.at("length_bytes"),coding.chunk_bytes);
        const auto required=index==0?coding.k1:coding.k2;
        if(j.at("axis")!=(index==0?"ROW":"COLUMN") || b.offset!=covered || b.length>coding.chunk_bytes-covered
            || b.offset%c.grouping.value_bytes || b.length%c.grouping.value_bytes) throw ConfigError("Cooperative partition");
        if(!b.length) {
            if((!dual && job.value("cooperative_protocol",std::string())!=rpc::cooperative_protocol && job.value("cooperative_protocol",std::string())!="scoped-stream-v2") || !j.at("decoder_node_id").is_null()
                || !j.at("helpers").is_array() || !j.at("helpers").empty()
                || !j.at("coefficients").is_array() || !j.at("coefficients").empty()) throw ConfigError("Cooperative disabled branch");
            p.branches.push_back(std::move(b)); continue;
        }
        b.decoder=rpc::number(j.at("decoder_node_id"),UINT32_MAX);
        if(b.decoder==p.target_node
            || !j.at("helpers").is_array() || j.at("helpers").size()!=required
            || !j.at("coefficients").is_array() || j.at("coefficients").size()!=required) throw ConfigError("Cooperative partition");
        std::vector<BlockCoordinate> coordinates; bool local=false;
        for(std::size_t i=0;i<required;++i) {
            const auto& descriptor=j.at("helpers")[i]; const auto node=rpc::number(descriptor.at("node_id"),UINT32_MAX);
            auto h=validate_storage(descriptor,c,node,false,owner && *owner!=node,
                dual || job.value("cooperative_protocol",std::string())==rpc::cooperative_protocol);
            if(node==p.target_node || !all_nodes.insert(node).second || h.stripe!=p.target.stripe || h.request!=p.target.request
                || h.offset!=b.offset || h.length!=b.length || (index==0?h.coordinate.row!=p.target.coordinate.row:h.coordinate.column!=p.target.coordinate.column))
                throw ConfigError("Cooperative helper");
            local=local || node==b.decoder; coordinates.push_back(h.coordinate); b.helpers.push_back(std::move(h));
            b.coefficients.push_back(rpc::number(j.at("coefficients")[i],255));
        }
        if(!local || b.coefficients!=cooperative_coefficients(coding,b.axis,p.target.coordinate,b.offset,b.length,coordinates))
            throw ConfigError("Cooperative decoder/coefficients");
        if(dual && rpc::number(j.at("helpers")[0].at("node_id"))!=b.decoder) throw ConfigError("Pipeline entry must be first helper");
        b.packets=(b.length+p.packet-1)/p.packet;
        if(b.packets>max_pipeline_packets) throw ConfigError("Cooperative packet count");
        covered+=b.length; p.branches.push_back(std::move(b));
    }
    if(covered!=coding.chunk_bytes) throw ConfigError("Cooperative incomplete coverage");
    return p;
}
Json coop_message(const Json& job,const char* op,std::size_t branch,std::size_t stream,std::uint32_t sequence) {
    return {{"rpc_version",1},{"op",op},{"request_id",job.at("request_id")},{"plan_sha256",job.at("plan_sha256")},
        {"branch_index",branch},{"stream_index",stream},{"sequence",sequence}};
}
void coop_binding(const Json& m,const Json& job,const char* op,std::size_t branch,std::size_t stream,std::uint32_t sequence) {
    if(m.at("rpc_version")!=1 || m.at("op")!=op || m.at("request_id")!=job.at("request_id") || m.at("plan_sha256")!=job.at("plan_sha256")
        || rpc::number(m.at("branch_index"))!=branch || rpc::number(m.at("stream_index"))!=stream || rpc::number(m.at("sequence"))!=sequence)
        throw ConfigError("Cooperative stream binding");
}
Json coop_packet(const Json& job,const CoopContext& p,std::size_t branch,std::size_t stream,std::uint32_t sequence,const Bytes& value,
                 const std::string& digest) {
    auto m=coop_message(job,"COOP_PACKET",branch,stream,sequence);
    m["offset_bytes"]=p.branches[branch].offset+sequence*p.packet; m["length_bytes"]=value.size();
    m["slice_sha256"]=digest; return m;
}
Bytes coop_receive_packet(int fd,const Json& job,const CoopContext& p,std::size_t branch,std::size_t stream,std::uint32_t sequence,
                          Deadline deadline,rpc::WireMetrics& wire,std::string& verified_digest) {
    Bytes value; auto m=rpc::receive(fd,deadline,wire,&value);
    rpc::fields(m,{"rpc_version","op","request_id","plan_sha256","branch_index","stream_index","sequence","offset_bytes","length_bytes","slice_sha256"});
    coop_binding(m,job,"COOP_PACKET",branch,stream,sequence);
    const auto& b=p.branches[branch]; const auto length=std::min(p.packet,b.length-sequence*p.packet);
    if(rpc::number(m.at("offset_bytes"))!=b.offset+sequence*p.packet || rpc::number(m.at("length_bytes"))!=length
        || value.size()!=length || sha256(value)!=rpc::digest(m.at("slice_sha256"))) throw ConfigError("Cooperative packet bounds/checksum");
    verified_digest=m.at("slice_sha256").get<std::string>();
    return value;
}
Json coop_wrapper(const Json& job,const char* op,std::size_t branch,Deadline deadline,std::optional<std::size_t> helper={}) {
    const auto remaining=std::chrono::duration_cast<std::chrono::milliseconds>(deadline-std::chrono::steady_clock::now()).count();
    if(remaining<=0) throw std::runtime_error("COOP_TIMEOUT");
    Json j={{"rpc_version",1},{"op",op},{"job",job},{"branch_index",branch},{"budget_ms",remaining}};
    if(helper) j["helper_index"]=*helper;
    return j;
}
struct CoopStream {
    Bytes value; Digest digest{}; Json receipt,packets=Json::array();
    Json ready_frame,end_frame,ack_frame;
    std::uint64_t end_received_ns{},rpc_sent{},rpc_received{};
    std::uint32_t completion_frames{};
};
CoopStream coop_read_stream(int fd,const Json& wrapper,const Json& job,const CoopContext& p,std::size_t branch,std::size_t stream,
                            Deadline deadline,rpc::WireMetrics& wire,PipeQueue<Bytes>* queue=nullptr,Bytes* destination=nullptr) {
    auto ready=rpc::receive(fd,deadline,wire);
    rpc::fields(ready,{"rpc_version","op","request_id","plan_sha256","branch_index","stream_index","sequence"});
    coop_binding(ready,job,"COOP_READY",branch,stream,0);
    CoopStream out; const auto& b=p.branches[branch]; WorkerHash hash;
    out.ready_frame=rpc::frame_json(wire.received_frame);
    if(queue && destination) throw ConfigError("Cooperative stream sink");
    if(destination && destination->size()!=p.target.length) throw ConfigError("Cooperative destination bounds");
    if(!queue && !destination) out.value.reserve(b.length);
    for(std::uint32_t sequence=0;sequence<b.packets;++sequence) {
        std::string digest; auto part=coop_receive_packet(fd,job,p,branch,stream,sequence,deadline,wire,digest);
        out.packets.push_back({{"sequence",sequence},{"offset_bytes",b.offset+sequence*p.packet},{"length_bytes",part.size()},
                              {"slice_sha256",digest},{"receive_frame",rpc::frame_json(wire.received_frame)}});
        hash.update(part);
        if(queue) queue->push(std::move(part),deadline);
        else if(destination) std::copy(part.begin(),part.end(),destination->begin()+b.offset+sequence*p.packet);
        else out.value.insert(out.value.end(),part.begin(),part.end());
    }
    auto end=rpc::receive(fd,deadline,wire);
    out.end_received_ns=rpc::now_ns();
    out.end_frame=rpc::frame_json(wire.received_frame);
    const bool modern=job.value("cooperative_protocol",std::string())==rpc::cooperative_protocol;
    if(modern) rpc::fields(end,{"rpc_version","op","request_id","plan_sha256","branch_index","stream_index","sequence","slice_sha256","receipt","status","request_sha256"});
    else rpc::fields(end,{"rpc_version","op","request_id","plan_sha256","branch_index","stream_index","sequence","slice_sha256","receipt"});
    coop_binding(end,job,"COOP_END",branch,stream,b.packets);
    out.digest=hash.finish();
    if(out.digest!=rpc::digest(end.at("slice_sha256")) || end.at("receipt").at("status")!="OK") throw ConfigError("Cooperative END checksum");
    out.receipt=end.at("receipt");
    auto ack=modern?end:rpc::receive(fd,deadline,wire);
    out.ack_frame=rpc::frame_json(wire.received_frame); out.completion_frames=modern?1:2;
    if(ack.at("status")!="OK" || ack.at("request_sha256")!=hex_encode(sha256(wrapper.dump()))) throw ConfigError("Cooperative final acknowledgement");
    out.rpc_sent=wire.sent; out.rpc_received=wire.received;
    return out;
}
Json coop_completed(const Json& request,const Json& job,const CoopContext& p,std::size_t branch,std::size_t stream,
                    const Json& receipt) {
    auto end=coop_message(job,"COOP_END",branch,stream,p.branches[branch].packets);
    end["slice_sha256"]=receipt.at("slice_sha256"); end["receipt"]=receipt;
    end["status"]="OK"; end["request_sha256"]=hex_encode(sha256(request.dump()));
    return end;
}
void coop_send_end(int fd,const Json& job,const CoopContext& p,std::size_t branch,std::size_t stream,const std::string& digest,
                   const Json& receipt,Deadline deadline,rpc::WireMetrics& wire) {
    auto end=coop_message(job,"COOP_END",branch,stream,p.branches[branch].packets);
    end["slice_sha256"]=digest; end["receipt"]=receipt; rpc::send(fd,end,deadline,wire);
}
template<class Emit> Json coop_read_local(const Json& descriptor,const StorageContext& s,std::uint32_t packet,
    const Config& c,NodeId node,MemcachedStore& cache,Deadline deadline,Json& report,Emit emit) {
    // The owner already validated its complete member list. Produce verified
    // DATA items as soon as one packet is available, rather than buffering the
    // whole assigned interval before the first send (also on the local path).
    const auto before=cache.metrics();
    Json timing={{"clock_domain",rpc::clock_domain()},{"started_ns",rpc::now_ns()},
        {"read_io_ns",0},{"first_input_ready_ns",0},{"last_input_ready_ns",0},{"read_completed_ns",0}};
    report["request_id"]=descriptor.at("request_id"); report["items"]=Json::array();
    report["coordinate"]=descriptor.at("coordinate"); report["offset_bytes"]=s.offset; report["length_bytes"]=s.length;
    WorkerHash hash; Bytes part; part.reserve(packet); std::uint64_t emitted=0;
    auto flush=[&] {
        if(part.empty()) return;
        const auto now=rpc::now_ns();
        if(timing.at("first_input_ready_ns")==0) timing["first_input_ready_ns"]=now;
        timing["last_input_ready_ns"]=now; emitted+=part.size();
        emit(std::move(part)); part=Bytes(); part.reserve(packet);
    };
    auto append=[&](const Bytes& value,std::size_t offset,std::size_t length) {
        hash.update(value.data()+offset,length);
        while(length) {
            const auto count=std::min<std::size_t>(packet-part.size(),length);
            part.insert(part.end(),value.begin()+offset,value.begin()+offset+count);
            offset+=count; length-=count; if(part.size()==packet) flush();
        }
    };
    auto get=[&](const std::string& key,std::uint64_t size,const Digest& expected) {
        const auto started=rpc::now_ns(); auto read=cache.get(node,key,deadline); const auto ended=rpc::now_ns();
        timing["read_io_ns"]=timing.at("read_io_ns").get<std::uint64_t>()+ended-started; timing["read_completed_ns"]=ended;
        const auto actual=read.result==CacheResult::Hit?sha256(read.value):Digest{};
        const bool valid=read.result==CacheResult::Hit && read.value.size()==size && actual==expected;
        record_item(report,{{"internal_key",key},{"operation","GET"},{"result",cache_result_name(read.result)},
            {"verified",valid},{"expected_sha256",hex_encode(expected)},
            {"actual_sha256",read.result==CacheResult::Hit?Json(hex_encode(actual)):Json(nullptr)},
            {"payload_bytes",read.value.size()},{"read_io_ns",ended-started}},!valid);
        if(!valid) throw std::runtime_error(read.result==CacheResult::Hit?"HELPER_CHECKSUM_MISMATCH":read.result==CacheResult::Miss?"HELPER_MISSING":"CACHE_UNAVAILABLE");
        return std::move(read.value);
    };
    if(s.role!=ChunkRole::Data) {
        const auto value=get(parity_item_key(c.dataset_id,s.stripe,s.coordinate),c.coding.parameters.chunk_bytes,s.expected);
        append(value,s.offset,s.length);
    } else {
        std::uint64_t io_ns=0;
        WorkerMemberReader reader(c,node,cache,s.extents,deadline,report,rpc::number(timing.at("started_ns")),io_ns);
        for(std::size_t i=0;i<s.extents.size();++i) {
            const auto& member=s.extents[i];
            const auto first=std::max(s.offset,member.offset),last=std::min(s.offset+s.length,member.offset+member.length);
            if(first>=last) continue;
            // Do not prefetch beyond the next output packet: the first packet
            // can leave before the rest of this interval has been read.
            const auto through=std::min(s.offset+s.length,first+packet-part.size());
            const auto value=reader.next(i,through);
            timing["read_completed_ns"]=reader.completed_ns();
            append(value,first-member.offset,last-first);
        }
        timing["read_io_ns"]=io_ns;
    }
    flush(); const auto digest=hash.finish();
    if(emitted!=s.length || (!s.offset && s.length==c.coding.parameters.chunk_bytes && digest!=s.expected))
        throw std::runtime_error("BLOCK_CHECKSUM_MISMATCH");
    timing["completed_ns"]=rpc::now_ns(); report["timing"]=timing; report["slice_sha256"]=hex_encode(digest);
    return {{"rpc_version",1},{"request_id",descriptor.at("request_id")},{"node_id",node},{"status","OK"},
        {"request_sha256",hex_encode(sha256(descriptor.dump()))},{"slice_sha256",hex_encode(digest)},
        {"offset_bytes",s.offset},{"length_bytes",s.length},{"verified_objects",0},{"timing",timing},
        {"cache_metrics",metrics(before,cache.metrics())}};
}
Json execute_cooperative_source(const Json& request,const Json& job,const CoopContext& p,const Config& c,NodeId node,
                               MemcachedStore& cache,Deadline deadline,Json& report,int parent,rpc::WireMetrics& wire,
                               std::function<void()>& after_response) {
    const auto branch=rpc::number(request.at("branch_index"),1),helper=rpc::number(request.at("helper_index"),p.branches[branch].helpers.size()-1);
    const auto& descriptor=job.at("branches")[branch].at("helpers")[helper];
    if(rpc::number(descriptor.at("node_id"))!=node) throw ConfigError("Cooperative source node");
    rpc::send(parent,coop_message(job,"COOP_READY",branch,helper,0),deadline,wire);
    report["op"]="COOP_SOURCE"; report["branch_index"]=branch; report["helper_index"]=helper;
    const auto& b=p.branches[branch]; std::uint32_t sequence=0;
    PipeQueue<Bytes> queue; Json receipt,read_report,packets=Json::array(); std::exception_ptr read_error,send_error;
    std::thread reader([&] {
        try { receipt=coop_read_local(descriptor,b.helpers[helper],p.packet,c,node,cache,deadline,read_report,
                    [&](Bytes part){ queue.push(std::move(part),deadline); }); }
        catch(...) { read_error=std::current_exception(); queue.abort(); }
    });
    try {
        for(;sequence<b.packets;++sequence) {
            auto part=queue.pop(deadline); const auto digest=hex_encode(sha256(part));
            rpc::send(parent,coop_packet(job,p,branch,helper,sequence,part,digest),deadline,wire,&part);
            packets.push_back({{"sequence",sequence},{"slice_sha256",digest},{"send_frame",rpc::frame_json(wire.sent_frame)}});
        }
    } catch(...) { send_error=std::current_exception(); queue.abort(); }
    reader.join();
    report["reader_sender_decoupled"]=true; report["queue_capacity_packets"]=PipeQueue<Bytes>::capacity;
    after_response=[&report,read_report=std::move(read_report),packets=std::move(packets)]() mutable {
        for(auto it=read_report.begin();it!=read_report.end();++it) report[it.key()]=std::move(it.value());
        report["packets"]=std::move(packets);
    };
    if(read_error) std::rethrow_exception(read_error);
    if(send_error) std::rethrow_exception(send_error);
    if(sequence!=b.packets) throw ConfigError("Cooperative source packet count");
    if(job.value("cooperative_protocol",std::string())==rpc::cooperative_protocol)
        return coop_completed(request,job,p,branch,helper,receipt);
    coop_send_end(parent,job,p,branch,helper,receipt.at("slice_sha256"),receipt,deadline,wire);
    return {{"status","OK"},{"request_id",job.at("request_id")},{"rpc_version",1}};
}
struct CoopInput {
    PipeQueue<Bytes> queue; CoopStream stream; Json log;
    std::mutex socket_mutex; int socket{-1};
};
Json execute_cooperative_aggregate(const Json& request,const Json& job,const CoopContext& p,const Config& c,NodeId node,
    MemcachedStore& cache,const rpc::Settings& settings,Deadline deadline,Json& report,int parent,rpc::WireMetrics& wire,
    const Json& manifest,std::uint64_t entered,std::uint64_t validated,std::function<void()>& after_response) {
    const auto branch=rpc::number(request.at("branch_index"),1); const auto& b=p.branches[branch];
    if(!b.length || node!=b.decoder) throw ConfigError("Cooperative aggregate node");
    rpc::send(parent,coop_message(job,"COOP_READY",branch,b.helpers.size(),0),deadline,wire);
    report["op"]="COOP_AGGREGATE"; report["request_id"]=job.at("request_id"); report["branch_index"]=branch;
    std::vector<std::unique_ptr<CoopInput>> inputs; for(std::size_t i=0;i<b.helpers.size();++i) inputs.emplace_back(new CoopInput);
    PipeQueue<Bytes> outputs; std::mutex error_mutex; std::exception_ptr failure;
    auto abort=[&](std::exception_ptr error) {
        { std::lock_guard<std::mutex> held(error_mutex); if(!failure) failure=error; }
        outputs.abort(); for(auto& input:inputs) {
            input->queue.abort(); std::lock_guard<std::mutex> held(input->socket_mutex);
            if(input->socket>=0) ::shutdown(input->socket,SHUT_RDWR);
        }
    };
    std::vector<std::thread> readers; std::thread sender; WorkerHash recovered_hash;
    std::vector<Json> packets(b.packets,Json::object()); std::uint64_t compute_ns=0,compute_completed=0,first_inputs_ready=0;
    const auto helpers_started=rpc::now_ns();
    try {
        for(std::size_t i=0;i<b.helpers.size();++i) readers.emplace_back([&,i] {
            auto& input=*inputs[i]; const auto& descriptor=job.at("branches")[branch].at("helpers")[i];
            try {
                const auto source=static_cast<NodeId>(rpc::number(descriptor.at("node_id")));
                if(source==node) {
                    input.stream.receipt=coop_read_local(descriptor,b.helpers[i],p.packet,c,node,cache,deadline,input.log,
                        [&](Bytes part){ input.queue.push(std::move(part),deadline); });
                    input.stream.digest=rpc::digest(input.stream.receipt.at("slice_sha256"));
                } else {
                    input.log["clock_domain"]=rpc::clock_domain(); input.log["started_ns"]=rpc::now_ns();
                    rpc::Socket peer(rpc::connect(settings.endpoints.at(source),deadline));
                    input.log["connected_ns"]=rpc::now_ns();
                    { std::lock_guard<std::mutex> held(input.socket_mutex); input.socket=peer.fd; }
                    try {
                        auto scoped=manifest;
                        scoped["branches"][branch]["helpers"][i]["members"]=descriptor.at("members");
                        auto wrapper=coop_wrapper(scoped,"COOP_SOURCE",branch,deadline,i); rpc::WireMetrics peer_wire;
                        rpc::send(peer.fd,wrapper,deadline,peer_wire);
                        input.log["request_frame"]=rpc::frame_json(peer_wire.sent_frame);
                        input.stream=coop_read_stream(peer.fd,wrapper,job,p,branch,i,deadline,peer_wire,&input.queue);
                        input.log["rpc_sent_bytes"]=peer_wire.sent; input.log["rpc_received_bytes"]=peer_wire.received;
                        input.log["ready_frame"]=input.stream.ready_frame;
                    } catch(...) {
                        { std::lock_guard<std::mutex> held(input.socket_mutex); input.socket=-1; } throw;
                    }
                    { std::lock_guard<std::mutex> held(input.socket_mutex); input.socket=-1; }
                }
                const auto& receipt=input.stream.receipt;
                const auto expected_gets=b.helpers[i].role==ChunkRole::Data?b.length/c.grouping.value_bytes:1;
                if(receipt.at("request_sha256")!=hex_encode(sha256(descriptor.dump())) || receipt.at("node_id")!=source
                    || rpc::number(receipt.at("offset_bytes"))!=b.offset || rpc::number(receipt.at("length_bytes"))!=b.length
                    || receipt.at("slice_sha256")!=hex_encode(input.stream.digest)
                    || rpc::number(receipt.at("cache_metrics").at("get_calls"))!=expected_gets
                    || rpc::number(receipt.at("cache_metrics").at("get_payload_bytes"))!=(b.helpers[i].role==ChunkRole::Data?b.length:c.coding.parameters.chunk_bytes))
                    throw ConfigError("Cooperative source receipt");
            } catch(...) { abort(std::current_exception()); }
        });
        sender=std::thread([&] {
            try {
                for(std::uint32_t sequence=0;sequence<b.packets;++sequence) {
                    auto part=outputs.pop(deadline);
                    rpc::send(parent,coop_packet(job,p,branch,b.helpers.size(),sequence,part,packets[sequence].at("slice_sha256")),deadline,wire,&part);
                    packets[sequence]["send_frame"]=rpc::frame_json(wire.sent_frame);
                }
            } catch(...) { abort(std::current_exception()); }
        });
        for(std::uint32_t sequence=0;sequence<b.packets;++sequence) {
            std::vector<Bytes> values; for(auto& input:inputs) values.push_back(input->queue.pop(deadline));
            if(!sequence) first_inputs_ready=rpc::now_ns();
            std::vector<const Bytes*> views; for(const auto& value:values) views.push_back(&value);
            const auto begin=rpc::now_ns(); auto part=hrkv_weighted_sum_views(b.coefficients,views); const auto end=rpc::now_ns();
            compute_ns+=end-begin; compute_completed=end;
            packets[sequence]={{"sequence",sequence},{"offset_bytes",b.offset+sequence*p.packet},{"length_bytes",part.size()},
                {"slice_sha256",hex_encode(sha256(part))},{"compute_started_ns",begin},{"compute_completed_ns",end},{"gf_compute_ns",end-begin}};
            recovered_hash.update(part); outputs.push(std::move(part),deadline);
        }
    } catch(...) { abort(std::current_exception()); }
    for(auto& reader:readers) if(reader.joinable()) reader.join();
    const auto helpers_verified=rpc::now_ns();
    if(sender.joinable()) sender.join();
    Json selected=Json::array(); std::uint64_t read_ns=0,inputs_arrived=0;
    for(std::size_t i=0;i<inputs.size();++i) {
        const auto source=rpc::number(job.at("branches")[branch].at("helpers")[i].at("node_id"));
        auto& input=*inputs[i]; const auto& receipt=input.stream.receipt;
        if(!receipt.is_null()) {
            const auto last=source==node?rpc::number(receipt.at("timing").at("last_input_ready_ns")):
                rpc::number(input.stream.packets.back().at("receive_frame").at("last_ns"));
            inputs_arrived=std::max(inputs_arrived,last);
            auto summary=receipt; summary.erase("items"); selected.push_back({{"node_id",source},{"local",source==node},
                {"coordinate",rpc::coordinate_json(b.helpers[i].coordinate)},{"coefficient",b.coefficients[i]},{"read",summary},
                {"rpc_sent_bytes",input.stream.rpc_sent},{"rpc_received_bytes",input.stream.rpc_received}});
            read_ns+=rpc::number(receipt.at("timing").at("read_io_ns"));
        }
    }
    if(failure) std::rethrow_exception(failure);
    const auto recovered_digest=hex_encode(recovered_hash.finish());
    Json receipt={{"status","OK"},{"axis",branch==0?"ROW":"COLUMN"},{"decoder_node_id",node},{"offset_bytes",b.offset},{"length_bytes",b.length},
        {"packet_count",b.packets},{"slice_sha256",recovered_digest},{"selected_helpers",selected},
        {"timing",{{"clock_domain",rpc::clock_domain()},{"gf_compute_ns",compute_ns},{"compute_completed_ns",compute_completed},{"read_io_sum_ns",read_ns},
            {"entered_ns",entered},{"validated_ns",validated},{"helpers_started_ns",helpers_started},
            {"first_inputs_ready_ns",first_inputs_ready},{"inputs_arrived_ns",inputs_arrived},{"helpers_verified_ns",helpers_verified},
            {"first_send_ns",packets.front().at("send_frame").at("first_ns")},{"last_send_ns",packets.back().at("send_frame").at("last_ns")}}}};
    auto diagnostics=std::make_shared<std::vector<std::unique_ptr<CoopInput>>>(std::move(inputs));
    after_response=[&report,node,diagnostics,packets=std::move(packets),receipt]() mutable {
        report["packets"]=std::move(packets); report["receipt"]=std::move(receipt); report["input_streams"]=Json::array();
        for(auto& source:*diagnostics) {
            auto& input=*source; const auto source_node=input.stream.receipt.at("node_id").get<NodeId>();
            if(source_node==node && input.log.contains("items"))
                for(const auto* key:{"items","item_counts","item_count","items_truncated"}) report[key]=std::move(input.log[key]);
            report["input_streams"].push_back({{"node_id",source_node},{"local",source_node==node},
                {"packets",std::move(input.stream.packets)},{"receipt",std::move(input.stream.receipt)},
                {"completion_frames",input.stream.completion_frames},{"rpc",std::move(input.log)}});
        }
    };
    if(job.value("cooperative_protocol",std::string())==rpc::cooperative_protocol)
        return coop_completed(request,job,p,branch,b.helpers.size(),receipt);
    coop_send_end(parent,job,p,branch,b.helpers.size(),recovered_digest,receipt,deadline,wire);
    return {{"status","OK"},{"request_id",job.at("request_id")},{"rpc_version",1}};
}
Json execute_cooperative(const Json& request,const Config& c,NodeId node,MemcachedStore& cache,const rpc::Settings& settings,
    Deadline deadline,Json& report,int parent,rpc::WireMetrics& wire,std::function<void()>& after_response,
    const rpc::Progress& progress={}) {
    const auto entered=rpc::now_ns();
    const bool root=request.at("op")=="REPAIR_COOPERATIVE";
    if(!root) {
        if(request.at("op")=="COOP_SOURCE") rpc::fields(request,{"rpc_version","op","job","branch_index","helper_index","budget_ms"});
        else rpc::fields(request,{"rpc_version","op","job","branch_index","budget_ms"});
        if(request.at("rpc_version")!=1 || (request.at("op")!="COOP_SOURCE" && request.at("op")!="COOP_AGGREGATE")) throw ConfigError("Cooperative operation");
    }
    const auto& job=root?request:request.at("job");
    const bool scoped=job.value("cooperative_protocol",std::string())==rpc::cooperative_protocol ||
                      job.value("cooperative_protocol",std::string())=="scoped-stream-v2" ||
                      job.value("cooperative_protocol",std::string())=="scoped-stream-v1";
    const auto manifest=scoped?rpc::cooperative_manifest(job):job;
    if(scoped && rpc::digest(job.at("plan_sha256"))!=rpc::plan_digest(manifest)) throw ConfigError("Cooperative plan digest");
    auto view=manifest;
    if(scoped) {
        if(rpc::number(job.at("target").at("node_id"))==node) view["target"]["members"]=job.at("target").at("members");
        for(std::size_t b=0;b<job.at("branches").size();++b)
            for(std::size_t i=0;i<job.at("branches")[b].at("helpers").size();++i)
                if(rpc::number(job.at("branches")[b].at("helpers")[i].at("node_id"))==node)
                    view["branches"][b]["helpers"][i]["members"]=job.at("branches")[b].at("helpers")[i].at("members");
    }
    auto p=validate_cooperative(view,c,scoped?std::optional<NodeId>(node):std::nullopt,scoped);
    const auto validated=rpc::now_ns();
    report["request_id"]=job.at("request_id"); report["op"]=request.at("op");
    report["cooperative_protocol"]=job.value("cooperative_protocol",std::string("legacy-v1"));
    report["preparation_timing"]={{"clock_domain",rpc::clock_domain()},{"entered_ns",entered},{"validated_ns",validated}};
    if(!root) {
        if(request.at("op")=="COOP_SOURCE") return execute_cooperative_source(request,job,p,c,node,cache,deadline,report,parent,wire,after_response);
        return execute_cooperative_aggregate(request,job,p,c,node,cache,settings,deadline,report,parent,wire,manifest,entered,validated,after_response);
    }
    if(node!=p.target_node) throw ConfigError("Cooperative target node");
    // Both readers write directly into disjoint, preallocated target ranges.
    // Futures are destroyed before block, including on an exception.
    Bytes block(c.coding.parameters.chunk_bytes);
    std::array<Json,2> probes;
    const auto started=rpc::now_ns(); std::array<std::future<CoopStream>,2> pending;
    for(std::size_t branch=0;branch<2;++branch) {
        if(!p.branches[branch].length) continue;
        pending[branch]=std::async(std::launch::async,[&,branch] {
        const auto& b=p.branches[branch]; auto branch_job=manifest;
        // Aggregates receive only their own branch's member lists to forward;
        // each source then receives only its own complete list.
        if(scoped) for(std::size_t i=0;i<b.helpers.size();++i)
            branch_job["branches"][branch]["helpers"][i]["members"]=job.at("branches")[branch].at("helpers")[i].at("members");
        auto wrapper=coop_wrapper(branch_job,"COOP_AGGREGATE",branch,deadline);
        auto& probe=probes[branch]; probe["clock_domain"]=rpc::clock_domain(); probe["started_ns"]=rpc::now_ns();
        rpc::Socket peer(rpc::connect(settings.endpoints.at(b.decoder),deadline)); rpc::WireMetrics peer_wire;
        probe["connected_ns"]=rpc::now_ns();
        rpc::send(peer.fd,wrapper,deadline,peer_wire);
        probe["request_frame"]=rpc::frame_json(peer_wire.sent_frame);
        auto stream=coop_read_stream(peer.fd,wrapper,job,p,branch,b.helpers.size(),deadline,peer_wire,nullptr,&block);
        probe["ready_frame"]=stream.ready_frame; probe["end_frame"]=stream.end_frame; probe["ack_frame"]=stream.ack_frame;
        return stream;
        });
    }
    Json branches=Json::array(); std::array<CoopStream,2> streams;
    for(std::size_t i=0;i<2;++i) {
        if(!p.branches[i].length) {
            const auto& b=job.at("branches")[i];
            Json skipped={{"status","SKIPPED"},{"axis",b.at("axis")},{"decoder_node_id",nullptr},
                {"offset_bytes",b.at("offset_bytes")},{"length_bytes",0},{"packet_count",0},
                {"selected_helpers",Json::array()},{"target_rpc_sent_bytes",0},{"target_rpc_received_bytes",0}};
            branches.push_back(skipped);
            continue;
        }
        auto& stream=streams[i]; stream=pending[i].get();
        stream.receipt["target_rpc_sent_bytes"]=stream.rpc_sent; stream.receipt["target_rpc_received_bytes"]=stream.rpc_received;
        branches.push_back(stream.receipt);
    }
    const auto streams_completed=rpc::now_ns();
    auto write=job.at("target"); write["op"]="WRITE_BLOCK";
    write["budget_ms"]=static_cast<std::uint64_t>(std::max<std::int64_t>(1,std::chrono::duration_cast<std::chrono::milliseconds>(deadline-std::chrono::steady_clock::now()).count()));
    Json written_report; const auto before=cache.metrics(); auto written=execute_storage(write,c,node,cache,deadline,written_report,nullptr,&block,progress);
    written["cache_metrics"]=metrics(before,cache.metrics()); written.erase("items"); report["writeback"]=written_report;
    report["items"]=written_report.at("items"); report["item_counts"]=written_report.at("item_counts");
    report["item_count"]=written_report.at("item_count"); report["items_truncated"]=written_report.at("items_truncated");
    std::uint64_t total=0; for(const auto& b:p.branches) total+=b.helpers.size()*b.length;
    Json receipt={{"status","OK"},{"rpc_version",1},{"request_id",job.at("request_id")},{"mode","COOPERATIVE"},{"axis","BOTH"},
        {"node_id",node},{"decoder_node_id",node},{"plan_sha256",job.at("plan_sha256")},{"target",rpc::coordinate_json(p.target.coordinate)},
        {"target_node_id",node},{"target_sha256",hex_encode(p.target.expected)},{"branches",branches},{"writeback",written},
        {"packet_bytes",p.packet},{"target_received_payload_bytes",p.target.length},{"total_worker_payload_bytes",total},
        {"streaming",true},{"axes_concurrent",p.branches[0].length>0 && p.branches[1].length>0},
        {"cooperative_protocol",job.value("cooperative_protocol",std::string("legacy-v1"))},
        {"timing",{{"clock_domain",rpc::clock_domain()},{"entered_ns",entered},{"validated_ns",validated},{"branches_started_ns",started},
            {"streams_completed_ns",streams_completed}}}};
    after_response=[&report,streams=std::move(streams),probes=std::move(probes),receipt]() mutable {
        report["receipt"]=receipt;
        report["branches"]=Json::array();
        for(std::size_t i=0;i<2;++i) {
            auto& stream=streams[i]; const bool active=receipt.at("branches")[i].at("status")!="SKIPPED";
            report["branches"].push_back({{"receipt",std::move(receipt["branches"][i])},{"packets",std::move(stream.packets)},
                {"end_received_ns",stream.end_received_ns},{"completion_frames",stream.completion_frames},
                {"rpc_probe",active?std::move(probes[i]):Json(nullptr)}});
        }
    };
    return receipt;
}
