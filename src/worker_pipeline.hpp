// Included in worker_cli.cpp. ECPipe's read/accumulate/send structure adapted
// to native Memcached items and framed TCP; no Redis or file-system dependency.
template<class T> class PipeQueue {
    std::mutex mutex_; std::condition_variable cv_; std::deque<T> values_; bool aborted_{};
public:
    static constexpr std::size_t capacity=2;
    void abort() { std::lock_guard<std::mutex> lock(mutex_); aborted_=true; cv_.notify_all(); }
    void push(T value,Deadline deadline) {
        std::unique_lock<std::mutex> lock(mutex_);
        if(!cv_.wait_until(lock,deadline,[&]{return aborted_ || values_.size()<capacity;})) throw std::runtime_error("PIPE_TIMEOUT");
        if(aborted_) throw std::runtime_error("PIPE_ABORTED");
        values_.push_back(std::move(value)); cv_.notify_all();
    }
    T pop(Deadline deadline) {
        std::unique_lock<std::mutex> lock(mutex_);
        if(!cv_.wait_until(lock,deadline,[&]{return aborted_ || !values_.empty();})) throw std::runtime_error("PIPE_TIMEOUT");
        if(aborted_) throw std::runtime_error("PIPE_ABORTED");
        auto value=std::move(values_.front()); values_.pop_front(); cv_.notify_all(); return value;
    }
};
struct PipelineContext {
    StorageContext target;
    NodeId target_node{},entry{};
    std::uint32_t packet_bytes{},packet_count{};
    std::vector<StorageContext> helpers;
    std::vector<NodeId> nodes;
    std::vector<std::uint8_t> coefficients;
    bool interval{};
    std::uint32_t offset{},length{};
};
PipelineContext validate_pipeline(const Json& j,const Config& c,std::optional<NodeId> scoped_node=std::nullopt) {
    const bool interval=j.at("op")=="REPAIR_PIPELINE_INTERVAL";
    if(interval) {
        rpc::fields(j,{"rpc_version","op","request_id","dataset_id","decoder_node_id","axis","target","helpers",
            "budget_ms","plan_sha256","packet_bytes","coefficients","pipeline_protocol","interval_offset_bytes","interval_length_bytes","parent_plan_sha256","branch_index"});
        if(j.at("pipeline_protocol")!=rpc::pipeline_protocol || rpc::number(j.at("branch_index"),1)!=(j.at("axis")=="ROW"?0U:1U))
            throw ConfigError("Interval pipeline protocol/axis");
        (void)rpc::digest(j.at("parent_plan_sha256"));
    } else if(j.contains("pipeline_protocol")) {
        rpc::fields(j,{"rpc_version","op","request_id","dataset_id","decoder_node_id","axis","target","helpers",
            "budget_ms","plan_sha256","packet_bytes","coefficients","pipeline_protocol"});
        if(j.at("pipeline_protocol")!=rpc::pipeline_protocol) throw ConfigError("Pipeline protocol");
    } else {
        rpc::fields(j,{"rpc_version","op","request_id","dataset_id","decoder_node_id","axis","target","helpers",
            "budget_ms","plan_sha256","packet_bytes","coefficients"});
        if(scoped_node) throw ConfigError("Scoped pipeline requires committed manifests");
    }
    if((!interval && j.at("op")!="REPAIR_PIPELINE") || rpc::number(j.at("rpc_version"))!=1
        || parse_id128(j.at("dataset_id").get<std::string>())!=c.dataset_id
        || rpc::digest(j.at("plan_sha256"))!=rpc::plan_digest(j)) throw ConfigError("Pipeline plan context");
    PipelineContext p; const auto& coding=c.coding.parameters;
    p.interval=interval;p.offset=interval?rpc::number(j.at("interval_offset_bytes"),coding.chunk_bytes):0;
    p.length=interval?rpc::number(j.at("interval_length_bytes"),coding.chunk_bytes):coding.chunk_bytes;
    if(!p.length || p.length>coding.chunk_bytes-p.offset || p.offset%c.grouping.value_bytes || p.length%c.grouping.value_bytes)
        throw ConfigError("Pipeline interval bounds");
    p.target_node=rpc::number(j.at("target").at("node_id"),UINT32_MAX);
    p.target=validate_storage(j.at("target"),c,p.target_node,false,scoped_node && *scoped_node!=p.target_node);
    p.entry=rpc::number(j.at("decoder_node_id"),UINT32_MAX);
    p.packet_bytes=rpc::number(j.at("packet_bytes"),coding.chunk_bytes);
    if(!p.packet_bytes || p.target.role!=ChunkRole::Data || p.target.offset || p.target.length!=coding.chunk_bytes
        || p.target.request!=parse_id128(j.at("request_id").get<std::string>())
        || !rpc::number(j.at("budget_ms"),max_repair_budget_ms) || (j.at("axis")!="ROW" && j.at("axis")!="COLUMN"))
        throw ConfigError("Pipeline bounds/axis");
    p.packet_count=(p.length+p.packet_bytes-1)/p.packet_bytes;
    if(p.packet_count>max_pipeline_packets) throw ConfigError("Pipeline packet count exceeds 262144");
    const auto axis=j.at("axis")=="ROW"?RepairAxis::Row:RepairAxis::Column;
    const auto required=axis==RepairAxis::Row?coding.k1:coding.k2;
    if(!j.at("helpers").is_array() || j.at("helpers").size()!=required
        || !j.at("coefficients").is_array() || j.at("coefficients").size()!=required) throw ConfigError("Pipeline helper count");
    std::set<NodeId> nodes; std::set<std::size_t> positions; std::vector<BlockCoordinate> coords;
    for(std::size_t i=0;i<required;++i) {
        const auto& descriptor=j.at("helpers")[i]; const auto node=static_cast<NodeId>(rpc::number(descriptor.at("node_id"),UINT32_MAX));
        auto h=validate_storage(descriptor,c,node,false,scoped_node && *scoped_node!=node,interval);
        if(node==p.target_node || !nodes.insert(node).second || !positions.insert(hrkv_block_index(coding,h.coordinate)).second
            || h.request!=p.target.request || h.stripe!=p.target.stripe || h.offset!=p.offset || h.length!=p.length
            || (axis==RepairAxis::Row?h.coordinate.row!=p.target.coordinate.row:h.coordinate.column!=p.target.coordinate.column))
            throw ConfigError("Pipeline helper binding");
        coords.push_back(h.coordinate); p.nodes.push_back(node); p.helpers.push_back(std::move(h));
        p.coefficients.push_back(rpc::number(j.at("coefficients")[i],255));
    }
    if(p.entry!=p.nodes.front() || p.coefficients!=JerasureCodec{}.plan_decode(coding,1,axis,p.target.coordinate,p.offset,p.length,coords).coefficients)
        throw ConfigError("Pipeline coefficients/entry");
    return p;
}
Json pipeline_message(const Json& job,const char* op,std::uint32_t sequence) {
    return {{"rpc_version",1},{"op",op},{"request_id",job.at("request_id")},
        {"plan_sha256",job.at("plan_sha256")},{"sequence",sequence}};
}
void validate_pipe_message(const Json& message,const Json& job,const char* op,std::uint32_t sequence) {
    if(message.at("rpc_version")!=1 || message.at("op")!=op || message.at("request_id")!=job.at("request_id")
        || message.at("plan_sha256")!=job.at("plan_sha256") || rpc::number(message.at("sequence"))!=sequence)
        throw ConfigError("Pipeline stream context/order");
}
Bytes receive_packet(int fd,const Json& job,const PipelineContext& p,std::uint32_t sequence,Deadline deadline,rpc::WireMetrics& wire,
                     std::string* verified_digest=nullptr) {
    Bytes value; const auto message=rpc::receive(fd,deadline,wire,&value);
    rpc::fields(message,{"rpc_version","op","request_id","plan_sha256","sequence","offset_bytes","length_bytes","slice_sha256"});
    validate_pipe_message(message,job,"PIPE_PACKET",sequence);
    const auto relative=sequence*p.packet_bytes,offset=p.offset+relative,length=std::min<std::uint32_t>(p.packet_bytes,p.length-relative);
    if(rpc::number(message.at("offset_bytes"))!=offset || rpc::number(message.at("length_bytes"))!=length
        || value.size()!=length || sha256(value)!=rpc::digest(message.at("slice_sha256"))) throw ConfigError("Pipeline packet checksum/bounds");
    if(verified_digest) *verified_digest=message.at("slice_sha256").get<std::string>();
    return value;
}
void validate_stages(const Json& stages,const PipelineContext& p,std::size_t count) {
    if(!stages.is_array() || stages.size()!=count) throw ConfigError("Pipeline verified stage count");
    for(std::size_t i=0;i<count;++i) {
        const auto& s=stages[i];
        if(rpc::number(s.at("stage_index"))!=i || rpc::number(s.at("node_id"))!=p.nodes[i]
            || rpc::number(s.at("coefficient"))!=p.coefficients[i] || s.at("source_sha256")!=hex_encode(p.helpers[i].expected)
            || rpc::number(s.at("packets_sent"))!=p.packet_count || rpc::number(s.at("payload_sent_bytes"))!=p.length)
            throw ConfigError("Pipeline verified source binding");
    }
}
// Shared target receiver for the original whole-block chain and each dual-axis
// interval. Neither path can advance to a write without a verified stream END.
Json receive_pipeline_target(int upstream,const Json& job,const PipelineContext& p,Deadline deadline,
    rpc::WireMetrics& wire,Bytes& block,Json& report,std::uint64_t entered,std::uint64_t validated,
    std::uint64_t prepared,Deadline started) {
    if(p.interval && block.size()!=p.target.length) throw ConfigError("Pipeline target buffer");
    if(!p.interval) { block.clear();block.reserve(p.target.length); }
    report["packets"]=Json::array();
    for(std::uint32_t sequence=0;sequence<p.packet_count;++sequence) {
        std::string digest;auto value=receive_packet(upstream,job,p,sequence,deadline,wire,&digest);
        const auto offset=p.offset+sequence*p.packet_bytes;
        report["packets"].push_back({{"sequence",sequence},{"offset_bytes",offset},{"length_bytes",value.size()},
            {"slice_sha256",digest},{"received_us",worker_elapsed(started)},{"receive_frame",rpc::frame_json(wire.received_frame)}});
        if(p.interval) std::copy(value.begin(),value.end(),block.begin()+offset);
        else block.insert(block.end(),value.begin(),value.end());
    }
    const auto end=rpc::receive(upstream,deadline,wire);const auto ended=rpc::now_ns();
    rpc::fields(end,{"rpc_version","op","request_id","plan_sha256","sequence","stages"});
    validate_pipe_message(end,job,"PIPE_END",p.packet_count);validate_stages(end.at("stages"),p,p.nodes.size());
    report["stages"]=end.at("stages");report["end_received_ns"]=ended;
    Json receipt={{"status","OK"},{"rpc_version",1},{"request_id",job.at("request_id")},{"plan_sha256",job.at("plan_sha256")},
        {"node_id",p.target_node},{"stages",end.at("stages")},{"hops",Json::array()},
        {"target_sha256",hex_encode(p.target.expected)},
        {"target_timing",{{"clock_domain",rpc::clock_domain()},{"entered_ns",entered},
            {"first_packet_ns",report.at("packets")[0].at("receive_frame").at("last_ns")},
            {"last_packet_ns",report.at("packets").back().at("receive_frame").at("last_ns")},{"end_received_ns",ended},
            {"validated_ns",validated},{"data_ready_ns",prepared}}}};
    return receipt;
}
struct PipelinePeer {
    NodeId node{}; std::size_t index{};
    Json request,probe;
    std::unique_ptr<rpc::Socket> socket;
    rpc::WireMetrics wire;
};
int accept_pipeline_data(int listener,int control,Deadline deadline,const std::function<void()>& check={}) {
    for(;;) {
        if(check) check();
        const auto left=std::chrono::duration_cast<std::chrono::milliseconds>(deadline-std::chrono::steady_clock::now()).count();
        if(left<=0) throw std::runtime_error("PIPE_TIMEOUT");
        pollfd fds[]={{listener,POLLIN,0},{control,POLLIN,0}};
        const auto polled=::poll(fds,2,static_cast<int>(std::min<std::int64_t>(left,check?100:1000)));
        if(polled<0 && errno==EINTR) continue;
        if(polled<0) throw std::runtime_error("PIPE_ACCEPT_FAILED");
        if(fds[1].revents) throw std::runtime_error("PIPE_CONTROL_CLOSED");
        if(fds[0].revents&POLLIN) {
            const int fd=::accept4(listener,nullptr,nullptr,SOCK_NONBLOCK|SOCK_CLOEXEC);
            if(fd<0 && (errno==EAGAIN || errno==EINTR)) continue;
            if(fd<0) throw std::runtime_error("PIPE_ACCEPT_FAILED");
            int enabled=1; (void)setsockopt(fd,IPPROTO_TCP,TCP_NODELAY,&enabled,sizeof(enabled));
            return fd;
        }
    }
}
Json execute_pipeline(const Json& request,const Config& c,NodeId node,MemcachedStore& cache,const rpc::Settings& settings,
    Deadline deadline,Json& report,int control_fd,rpc::WireMetrics& control_wire,int listener) {
    const auto entered=rpc::now_ns();
    const bool root=request.at("op")=="REPAIR_PIPELINE" || request.at("op")=="REPAIR_PIPELINE_INTERVAL";
    if(!root) rpc::fields(request,{"rpc_version","op","job","stage_index","budget_ms"});
    const auto& job=root?request:request.at("job");
    const bool prepared_stage=request.at("op")=="PIPELINE_PREPARE";
    const bool parallel=prepared_stage || (root && job.value("pipeline_protocol",std::string())==rpc::pipeline_protocol);
    Json manifest,entry_view;
    if(root && parallel) {
        manifest=rpc::pipeline_manifest(job);entry_view=manifest;
        entry_view["helpers"][0]["members"]=job.at("helpers").at(0).at("members");
    }
    // Each complete member list is checked once, by the node which uses it.
    // The common manifest binds all headers, coefficients and member hashes.
    const auto p=validate_pipeline(root && parallel?entry_view:job,c,parallel?std::optional<NodeId>(node):std::nullopt);
    const auto validated=rpc::now_ns();
    const auto index=root?0:rpc::number(request.at("stage_index"),p.nodes.size());
    if(!root && (request.at("rpc_version")!=1 || (request.at("op")!="PIPELINE_STAGE" && !prepared_stage))) throw ConfigError("Pipeline stage operation");
    if(prepared_stage && index==0) throw ConfigError("Pipeline entry is controlled by the Coordinator");
    const bool target=index==p.nodes.size();
    if(p.interval && target) throw ConfigError("Dual pipeline target is owned by its parent task");
    if(node!=(target?p.target_node:p.nodes[index])) throw ConfigError("Pipeline stage node");
    report["op"]=root?(p.interval?"REPAIR_PIPELINE_INTERVAL":"REPAIR_PIPELINE"):"PIPELINE_STAGE"; report["request_id"]=job.at("request_id");
    report["plan_sha256"]=job.at("plan_sha256"); report["stage_index"]=index;
    report["pipeline_protocol"]=parallel?rpc::pipeline_protocol:"recursive-v1";
    const auto started=std::chrono::steady_clock::now();
    const auto remaining=[&] {
        const auto n=std::chrono::duration_cast<std::chrono::milliseconds>(deadline-std::chrono::steady_clock::now()).count();
        if(n<=0) throw std::runtime_error("PIPE_TIMEOUT");
        return static_cast<std::uint64_t>(n);
    };
    std::vector<std::unique_ptr<PipelinePeer>> peers;
    std::uint64_t dispatch_started{},plans_prepared{};
    if(root && parallel) {
        for(std::size_t stage=1;stage<=p.nodes.size()-(p.interval?1:0);++stage) {
            auto peer=std::make_unique<PipelinePeer>(); peer->index=stage;
            peer->node=stage==p.nodes.size()?p.target_node:p.nodes[stage];
            auto scoped=manifest;
            if(stage==p.nodes.size()) scoped["target"]["members"]=job.at("target").at("members");
            else scoped["helpers"][stage]["members"]=job.at("helpers")[stage].at("members");
            peer->request={{"rpc_version",1},{"op","PIPELINE_PREPARE"},{"job",std::move(scoped)},
                {"stage_index",stage},{"budget_ms",remaining()}};
            peers.push_back(std::move(peer));
        }
        dispatch_started=rpc::now_ns();
        // Bounded fanout. Typical 2/4/8-helper profiles fit in one batch.
        for(std::size_t first=0;first<peers.size();first+=16) {
            std::vector<std::future<void>> work;
            for(std::size_t i=first;i<std::min(first+16,peers.size());++i) {
                auto* peer=peers[i].get();
                work.push_back(std::async(std::launch::async,[&,peer] {
                    peer->probe["started_ns"]=rpc::now_ns();
                    peer->socket=std::make_unique<rpc::Socket>(rpc::connect(settings.endpoints.at(peer->node),
                        std::min(deadline,std::chrono::steady_clock::now()+std::chrono::milliseconds(settings.rpc_timeout_ms))));
                    rpc::send(peer->socket->fd,peer->request,deadline,peer->wire);
                    peer->probe["request_frame"]=rpc::frame_json(peer->wire.sent_frame);
                    const auto ready=rpc::receive(peer->socket->fd,deadline,peer->wire);
                    validate_pipe_message(ready,job,"PIPE_PREPARED",peer->index);
                    rpc::fields(ready,{"rpc_version","op","request_id","plan_sha256","sequence"});
                    peer->probe["prepared_frame"]=rpc::frame_json(peer->wire.received_frame);
                    peer->probe["prepared_ns"]=rpc::now_ns();
                }));
            }
            std::exception_ptr error;
            for(auto& item:work) try { item.get(); } catch(...) { if(!error) error=std::current_exception(); }
            if(error) std::rethrow_exception(error);
        }
        plans_prepared=rpc::now_ns();
        for(auto& peer:peers) {
            rpc::send(peer->socket->fd,pipeline_message(job,"PIPE_START",peer->index),deadline,peer->wire);
            peer->probe["start_frame"]=rpc::frame_json(peer->wire.sent_frame);
        }
    } else if(prepared_stage) {
        report["prepare_completed_ns"]=validated;
        rpc::send(control_fd,pipeline_message(job,"PIPE_PREPARED",index),deadline,control_wire);
        const auto start=rpc::receive(control_fd,deadline,control_wire);
        rpc::fields(start,{"rpc_version","op","request_id","plan_sha256","sequence"});
        validate_pipe_message(start,job,"PIPE_START",index);
    }
    rpc::Socket incoming,downstream;
    rpc::WireMetrics data_upstream_wire,downstream_wire;
    int upstream=control_fd;
    auto& upstream_wire=prepared_stage?data_upstream_wire:control_wire;
    if(!target) {
        const auto next=index+1;
        const auto next_node=next==p.nodes.size()?p.target_node:p.nodes[next];
        downstream.fd=rpc::connect(settings.endpoints.at(next_node),
            std::min(deadline,std::chrono::steady_clock::now()+std::chrono::milliseconds(settings.rpc_timeout_ms)));
        const Json setup=parallel?pipeline_message(job,"PIPE_CONNECT",next):Json{
            {"rpc_version",1},{"op","PIPELINE_STAGE"},{"job",job},{"stage_index",next},{"budget_ms",remaining()}};
        report["next_node_id"]=next_node; report["setup_request_sha256"]=hex_encode(sha256(setup.dump()));
        rpc::send(downstream.fd,setup,deadline,downstream_wire);
    }
    if(prepared_stage) {
        incoming.fd=accept_pipeline_data(listener,control_fd,deadline); upstream=incoming.fd;
        const auto hello=rpc::receive(upstream,deadline,upstream_wire);
        rpc::fields(hello,{"rpc_version","op","request_id","plan_sha256","sequence"});
        validate_pipe_message(hello,job,"PIPE_CONNECT",index);
        report["data_request_sha256"]=hex_encode(sha256(hello.dump()));
        report["data_request_frame"]=rpc::frame_json(upstream_wire.received_frame);
    }
    if(!target) {
        const auto ready=rpc::receive(downstream.fd,deadline,downstream_wire);
        rpc::fields(ready,{"rpc_version","op","request_id","plan_sha256","sequence"});
        validate_pipe_message(ready,job,"PIPE_READY",index+1);
    }
    const auto prepared_ns=rpc::now_ns();
    if(root && p.interval) rpc::send(control_fd,pipeline_message(job,"PIPE_BRANCH_READY",0),deadline,control_wire);
    if(!root) rpc::send(upstream,pipeline_message(job,"PIPE_READY",index),deadline,upstream_wire);
    auto finish_stage=[&](Json receipt) {
        if(!prepared_stage) return receipt;
        rpc::send(upstream,receipt,deadline,upstream_wire);
        report["data_rpc_sent_bytes"]=upstream_wire.sent;
        report["data_rpc_received_bytes"]=upstream_wire.received;
        return Json{{"status","OK"},{"rpc_version",1},{"request_id",job.at("request_id")},
            {"plan_sha256",job.at("plan_sha256")},{"stage_index",index},{"node_id",node}};
    };
    if(target) {
        Bytes block;
        auto receipt=receive_pipeline_target(upstream,job,p,deadline,upstream_wire,block,report,entered,validated,prepared_ns,started);
        // No target SET occurs until all input stages and the entire recovered
        // block are verified. Incomplete, reordered or corrupt streams abort.
        auto write=job.at("target"); write["op"]="WRITE_BLOCK"; write["budget_ms"]=remaining();
        const auto before=cache.metrics(); Json local;
        auto written=execute_storage(write,c,node,cache,deadline,local,nullptr,&block,
            [&](const Json& event) { rpc::send(upstream,event,deadline,upstream_wire); });
        written["cache_metrics"]=metrics(before,cache.metrics());
        report["writeback"]=rpc::without_payload(local);receipt["writeback"]=written;
        return finish_stage(std::move(receipt));
    }
    const auto next=index+1;
    const auto next_node=next==p.nodes.size()?p.target_node:p.nodes[next];
    PipeQueue<Bytes> inputs,outputs; std::mutex error_mutex; std::exception_ptr failure;
    auto abort=[&](std::exception_ptr e) {
        { std::lock_guard<std::mutex> lock(error_mutex); if(!failure) failure=e; }
        inputs.abort(); outputs.abort(); ::shutdown(downstream.fd,SHUT_RDWR);
        if(!root) ::shutdown(upstream,SHUT_RD);
    };
    const auto before=cache.metrics(); Json read_report={{"items",Json::array()}}; std::uint64_t read_total=0;
    std::vector<Json> packet_events(p.packet_count,Json::object());
    WorkerHash source_hash; Digest source_slice{};std::uint64_t source_bytes=0,read_finished{},first_sent{},last_sent{},compute_finished{};
    std::thread reader,sender;
    try {
        reader=std::thread([&] {
            try {
                const auto& own=p.helpers[index]; std::size_t member=0; Bytes item; std::uint64_t item_offset=0;
                const auto base_ns=std::chrono::duration_cast<std::chrono::nanoseconds>(started.time_since_epoch()).count();
                WorkerMemberReader reader(c,node,cache,own.extents,deadline,read_report,base_ns,read_total);
                auto get=[&](const std::string& key,std::uint64_t size,const Digest& expected) {
                    const auto began=worker_elapsed(started); const auto io_started=rpc::now_ns(); auto result=cache.get(node,key,deadline); const auto io_ns=rpc::now_ns()-io_started;
                    read_total+=io_ns;
                    const auto actual=result.result==CacheResult::Hit?sha256(result.value):Digest{};
                    const bool valid=result.result==CacheResult::Hit && result.value.size()==size && actual==expected;
                    Json diagnostic={{"internal_key",key},{"operation","GET"},{"result",cache_result_name(result.result)},
                        {"payload_bytes",result.result==CacheResult::Hit?result.value.size():0},{"verified",valid},
                        {"expected_sha256",hex_encode(expected)},{"actual_sha256",result.result==CacheResult::Hit?Json(hex_encode(actual)):Json(nullptr)},
                        {"start_us",began},{"end_us",worker_elapsed(started)},{"read_io_ns",io_ns}};
                    read_report["last_item"]=diagnostic; record_item(read_report,std::move(diagnostic),!valid);
                    if(!valid) throw std::runtime_error(result.result==CacheResult::Hit?"HELPER_CHECKSUM_MISMATCH":"HELPER_MISSING");
                    return std::move(result.value);
                };
                if(own.role!=ChunkRole::Data) item=get(parity_item_key(c.dataset_id,own.stripe,own.coordinate),c.coding.parameters.chunk_bytes,own.expected);
                for(std::uint32_t sequence=0;sequence<p.packet_count;++sequence) {
                    const auto relative=sequence*p.packet_bytes,offset=p.offset+relative,length=std::min<std::uint32_t>(p.packet_bytes,p.length-relative);
                    Bytes part; part.reserve(length);
                    if(own.role!=ChunkRole::Data) part.assign(item.begin()+offset,item.begin()+offset+length);
                    else while(part.size()<length) {
                        const auto position=offset+part.size();
                        if(item.empty() || position>=item_offset+item.size()) {
                            const auto& m=own.extents.at(member); item_offset=m.offset;
                            item=reader.next(member++,offset+length);
                        }
                        const auto amount=std::min<std::size_t>(length-part.size(),item_offset+item.size()-position);
                        part.insert(part.end(),item.begin()+position-item_offset,item.begin()+position-item_offset+amount);
                    }
                    source_hash.update(part); source_bytes+=part.size();
                    // Verify the complete source before making its final packet
                    // available; successful END also requires upstream END.
                    if(sequence+1==p.packet_count) {
                        source_slice=source_hash.finish();
                        if(!p.offset && p.length==c.coding.parameters.chunk_bytes && source_slice!=own.expected)
                            throw std::runtime_error("BLOCK_CHECKSUM_MISMATCH");
                    }
                    inputs.push(std::move(part),deadline);
                }
                read_finished=worker_elapsed(started);
            } catch(...) { abort(std::current_exception()); }
        });
        sender=std::thread([&] {
            try {
                for(std::uint32_t sequence=0;sequence<p.packet_count;++sequence) {
                    const auto value=outputs.pop(deadline); auto message=pipeline_message(job,"PIPE_PACKET",sequence);
                    message["offset_bytes"]=p.offset+sequence*p.packet_bytes; message["length_bytes"]=value.size();
                    message["slice_sha256"]=packet_events[sequence].at("output_sha256");
                    // Main and sender never mutate the same event concurrently:
                    // queue publication transfers its ownership to the sender.
                    packet_events[sequence]["send_start_us"]=worker_elapsed(started);
                    const auto before_send=downstream_wire.sent;
                    rpc::send(downstream.fd,message,deadline,downstream_wire,&value);
                    packet_events[sequence]["send_frame"]=rpc::frame_json(downstream_wire.sent_frame);
                    last_sent=worker_elapsed(started); if(!sequence) first_sent=last_sent;
                    packet_events[sequence]["send_end_us"]=last_sent;
                    packet_events[sequence]["socket_sent_bytes"]=downstream_wire.sent-before_send;
                }
            } catch(...) { abort(std::current_exception()); }
        });
        for(std::uint32_t sequence=0;sequence<p.packet_count;++sequence) {
            Bytes incoming; std::string incoming_digest;
            if(index) incoming=receive_packet(upstream,job,p,sequence,deadline,upstream_wire,&incoming_digest);
            const auto incoming_frame=rpc::frame_json(upstream_wire.received_frame);
            const auto own=inputs.pop(deadline); if(!index) incoming=Bytes(own.size(),0);
            const auto began=worker_elapsed(started); const auto gf_started=rpc::now_ns();
            auto value=hrkv_weighted_sum_views({1,p.coefficients[index]},{&incoming,&own}); const auto gf_ns=rpc::now_ns()-gf_started;
            packet_events[sequence]={{"sequence",sequence},{"offset_bytes",p.offset+sequence*p.packet_bytes},{"length_bytes",value.size()},
                {"input_sha256",index?incoming_digest:hex_encode(sha256(incoming))},{"own_sha256",hex_encode(sha256(own))},{"output_sha256",hex_encode(sha256(value))},
                {"compute_start_us",began},{"compute_end_us",worker_elapsed(started)},{"gf_compute_ns",gf_ns}};
            if(index) packet_events[sequence]["receive_frame"]=incoming_frame;
            compute_finished=worker_elapsed(started); outputs.push(std::move(value),deadline);
        }
    } catch(...) { abort(std::current_exception()); }
    if(reader.joinable()) reader.join();
    if(sender.joinable()) sender.join();
    report["packets"]=packet_events;
    for(const auto* key:{"items","item_count","item_counts","items_truncated"})
        if(read_report.contains(key)) report[key]=std::move(read_report[key]);
    if(read_report.contains("last_item")) report["last_item"]=std::move(read_report["last_item"]);
    report["next_rpc_sent_bytes"]=downstream_wire.sent;
    report["next_rpc_received_bytes"]=downstream_wire.received;
    if(failure) std::rethrow_exception(failure);
    Json stages=Json::array();
    if(index) {
        const auto end=rpc::receive(upstream,deadline,upstream_wire);
        rpc::fields(end,{"rpc_version","op","request_id","plan_sha256","sequence","stages"});
        validate_pipe_message(end,job,"PIPE_END",p.packet_count); stages=end.at("stages"); validate_stages(stages,p,index);
    }
    std::uint64_t gf_total=0;
    for(const auto& e:packet_events) gf_total+=rpc::number(e.at("gf_compute_ns"));
    Json stage={{"stage_index",index},{"node_id",node},{"next_node_id",next_node},{"coefficient",p.coefficients[index]},
        {"source_sha256",hex_encode(p.helpers[index].expected)},
        {"packets_sent",p.packet_count},{"payload_sent_bytes",source_bytes},
        {"cache_metrics",metrics(before,cache.metrics())},{"read_finished_us",report.at("last_item").at("end_us")},
        {"producer_finished_us",read_finished},{"first_packet_sent_us",first_sent},
        {"last_packet_sent_us",last_sent},{"compute_finished_us",compute_finished},{"queue_capacity_packets",PipeQueue<Bytes>::capacity},
        {"reader_sender_overlap",first_sent<rpc::number(report.at("last_item").at("end_us"))},
        {"producer_sender_overlap",first_sent<read_finished},{"compute_sender_overlap",first_sent<compute_finished},
        {"timing",{{"clock_domain",rpc::clock_domain()},{"entered_ns",entered},{"ready_ns",prepared_ns},{"validated_ns",validated},
            {"gf_compute_ns",gf_total},{"read_io_ns",read_total}}}};
    if(p.interval) stage["source_slice_sha256"]=hex_encode(source_slice);
    stages.push_back(stage); auto end=pipeline_message(job,"PIPE_END",p.packet_count); end["stages"]=stages;
    rpc::send(downstream.fd,end,deadline,downstream_wire);
    auto receipt=rpc::receive_reply(downstream.fd,deadline,downstream_wire,nullptr,[&](const Json& event) {
        rpc::validate_set_complete(event,job.at("target"));
        // Each hop is already waiting for its downstream completion. Forward
        // immediately, while the target independently performs its GET audit.
        rpc::send(upstream,event,deadline,upstream_wire);
    });
    report["next_rpc_sent_bytes"]=downstream_wire.sent; report["next_rpc_received_bytes"]=downstream_wire.received;
    if(receipt.at("status")!="OK" || receipt.at("request_id")!=job.at("request_id")
        || receipt.at("plan_sha256")!=job.at("plan_sha256") || receipt.at("target_sha256")!=hex_encode(p.target.expected))
        throw std::runtime_error("PIPE_DOWNSTREAM_FAILED");
    validate_stages(receipt.at("stages"),p,p.nodes.size());
    std::uint64_t packet_wire=0;
    for(const auto& event:packet_events) packet_wire+=rpc::number(event.at("socket_sent_bytes"));
    receipt["hops"].insert(receipt["hops"].begin(),Json{{"stage_index",index},{"from_node_id",node},{"to_node_id",next_node},
        {"rpc_sent_bytes",downstream_wire.sent},{"rpc_received_bytes",downstream_wire.received},
        {"packet_socket_sent_bytes",packet_wire},{"payload_bytes",source_bytes},{"packet_count",p.packet_count}});
    report["stage_metrics"]=stage;
    // Bind the reply to this hop rather than forwarding a downstream binding.
    receipt.erase("request_sha256");
    if(!root) return finish_stage(std::move(receipt));
    if(parallel) {
        receipt["pipeline_protocol"]=rpc::pipeline_protocol;
        receipt["prepare_hops"]=Json::array(); report["prepare_events"]=Json::array();
        std::uint64_t prepare_sent=0,prepare_received=0;
        for(auto& peer:peers) {
            const auto ack=rpc::receive(peer->socket->fd,deadline,peer->wire);
            if(ack.at("status")!="OK" || ack.at("request_id")!=job.at("request_id")
                || ack.at("plan_sha256")!=job.at("plan_sha256")
                || rpc::number(ack.at("node_id"))!=peer->node || rpc::number(ack.at("stage_index"))!=peer->index
                || ack.at("request_sha256")!=hex_encode(sha256(peer->request.dump())))
                throw std::runtime_error("PIPE_PREPARE_CONFIRMATION");
            peer->probe["complete_frame"]=rpc::frame_json(peer->wire.received_frame);
            peer->probe["node_id"]=peer->node; peer->probe["stage_index"]=peer->index;
            peer->probe["request_sha256"]=ack.at("request_sha256");
            peer->probe["rpc_sent_bytes"]=peer->wire.sent; peer->probe["rpc_received_bytes"]=peer->wire.received;
            report["prepare_events"].push_back(peer->probe);
            receipt["prepare_hops"].push_back({{"from_node_id",node},{"to_node_id",peer->node},{"stage_index",peer->index},
                {"rpc_sent_bytes",peer->wire.sent},{"rpc_received_bytes",peer->wire.received}});
            prepare_sent+=peer->wire.sent; prepare_received+=peer->wire.received;
        }
        receipt["pipeline_prepare_rpc_sent_bytes"]=prepare_sent;
        receipt["pipeline_prepare_rpc_received_bytes"]=prepare_received;
    }
    receipt["node_id"]=node; receipt["decoder_node_id"]=node; receipt["mode"]=p.interval?"PIPELINE_INTERVAL":"PIPELINE";
    if(p.interval) {
        receipt["parent_plan_sha256"]=job.at("parent_plan_sha256");receipt["branch_index"]=job.at("branch_index");
        receipt["interval_offset_bytes"]=p.offset;receipt["interval_length_bytes"]=p.length;
        receipt["offset_bytes"]=p.offset;receipt["length_bytes"]=p.length;
    }
    receipt["axis"]=job.at("axis"); receipt["target"]=rpc::coordinate_json(p.target.coordinate); receipt["target_node_id"]=p.target_node;
    receipt["packet_bytes"]=p.packet_bytes; receipt["packet_count"]=p.packet_count; receipt["selected_helpers"]=Json::array();
    std::uint64_t gets=0,bytes=0,sent=0,received=0;
    for(std::size_t i=0;i<p.nodes.size();++i) {
        receipt["selected_helpers"].push_back({{"coordinate",rpc::coordinate_json(p.helpers[i].coordinate)},
            {"node_id",p.nodes[i]},{"role",rpc::role_name(p.helpers[i].role)},{"slice_sha256",hex_encode(p.helpers[i].expected)},
            {"coefficient",p.coefficients[i]},{"local",i==0}});
        const auto& m=receipt.at("stages")[i].at("cache_metrics");
        gets+=rpc::number(m.at("get_calls")); bytes+=rpc::number(m.at("get_payload_bytes"));
        sent+=rpc::number(m.at("socket_sent_bytes")); received+=rpc::number(m.at("socket_received_bytes"));
    }
    receipt["helper_get_calls"]=gets; receipt["helper_payload_bytes"]=bytes;
    receipt["helper_cache_socket_sent_bytes"]=sent; receipt["helper_cache_socket_received_bytes"]=received;
    receipt["mathematical_input_bytes"]=p.nodes.size()*p.length; receipt["worker_slice_bytes"]=p.nodes.size()*p.length;
    receipt["local_input_bytes"]=p.length; receipt["remote_helper_payload_bytes"]=(p.nodes.size()-1)*p.length;
    receipt["pipeline_helper_payload_bytes"]=(p.nodes.size()-1)*p.length;
    receipt["writeback_payload_bytes"]=p.length; receipt["pipeline_total_payload_bytes"]=p.nodes.size()*p.length;
    std::uint64_t chain_sent=0,chain_received=0;
    for(const auto& hop:receipt.at("hops")) { chain_sent+=rpc::number(hop.at("rpc_sent_bytes")); chain_received+=rpc::number(hop.at("rpc_received_bytes")); }
    receipt["pipeline_rpc_sent_bytes"]=chain_sent; receipt["pipeline_rpc_received_bytes"]=chain_received;
    receipt["timing"]=stage.at("timing");
    if(parallel) {
        receipt["timing"]["dispatch_started_ns"]=dispatch_started;
        receipt["timing"]["plans_prepared_ns"]=plans_prepared;
    }
    receipt["execution_us"]=worker_elapsed(started); report["receipt"]=rpc::without_payload(receipt);
    return receipt;
}
