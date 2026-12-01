// Two independent invocations of the single-axis ECPipe engine. The target
// owns both terminal receivers and performs exactly one whole-block write.
class DualPipelineCancellation {
    std::mutex mutex_;std::vector<int> sockets_;std::exception_ptr error_;
public:
    void add(int fd) {
        std::lock_guard<std::mutex> held(mutex_);sockets_.push_back(fd);
        if(error_) ::shutdown(fd,SHUT_RDWR);
    }
    void fail(std::exception_ptr error) {
        std::lock_guard<std::mutex> held(mutex_);
        if(!error_) error_=error;
        for(auto fd:sockets_) ::shutdown(fd,SHUT_RDWR);
    }
    void check() { std::lock_guard<std::mutex> held(mutex_);if(error_) std::rethrow_exception(error_); }
};
Json execute_dual_pipeline(const Json& job,const Config& c,NodeId node,MemcachedStore& cache,const rpc::Settings& settings,
    Deadline deadline,Json& report,int control,int listener,const rpc::Progress& progress,std::function<void()>& after_response) {
    const auto entered=rpc::now_ns();const auto started=std::chrono::steady_clock::now();
    auto view=rpc::cooperative_manifest(job);view["target"]["members"]=job.at("target").at("members");
    const auto p=validate_cooperative(view,c,node);
    if(job.at("op")!="REPAIR_DUAL_PIPELINE" || job.at("dual_pipeline_protocol")!=rpc::dual_pipeline_protocol || node!=p.target_node)
        throw ConfigError("Dual pipeline target/operation");
    const auto validated=rpc::now_ns();
    report["op"]="REPAIR_DUAL_PIPELINE";report["request_id"]=job.at("request_id");report["plan_sha256"]=job.at("plan_sha256");
    report["dual_pipeline_protocol"]=rpc::dual_pipeline_protocol;
    Bytes block(c.coding.parameters.chunk_bytes);DualPipelineCancellation cancellation;
    // Sockets outlive all futures, including error unwinding. Cancellation can
    // shut them down without ever touching a closed/reused descriptor.
    std::array<std::unique_ptr<rpc::Socket>,2> controls,incoming;
    std::unique_ptr<rpc::Socket> accepting;
    std::array<Json,2> child,stream_report,control_report,branches;
    std::array<Json,2> terminals;
    std::array<rpc::WireMetrics,2> terminal_wire;
    std::array<PipelineContext,2> contexts;
    std::array<std::future<Json>,2> executions,receivers;
    const auto branches_started=rpc::now_ns();std::size_t active=0;
    std::uint64_t streams_completed{};Json written_report,written;
    try {
        for(std::size_t i=0;i<2;++i) {
            if(!p.branches[i].length) {
                branches[i]={{"status","SKIPPED"},{"axis",job.at("branches")[i].at("axis")},{"decoder_node_id",nullptr},
                    {"offset_bytes",p.branches[i].offset},{"length_bytes",0},{"packet_count",0},{"selected_helpers",Json::array()},
                    {"target_control_rpc_sent_bytes",0},{"target_control_rpc_received_bytes",0}};
                stream_report[i]={{"packets",Json::array()},{"end_received_ns",0}};
                continue;
            }
            ++active;child[i]=rpc::dual_pipeline_branch(job,i);
            auto own_view=rpc::pipeline_manifest(child[i]);own_view["target"]["members"]=job.at("target").at("members");
            contexts[i]=validate_pipeline(own_view,c,node);
            executions[i]=std::async(std::launch::async,[&,i] {
                try {
                    const auto& entry=settings.endpoints.at(p.branches[i].decoder);
                    rpc::WireMetrics wire;Json probe={{"clock_domain",rpc::clock_domain()},{"started_ns",rpc::now_ns()}};
                    controls[i]=std::make_unique<rpc::Socket>(rpc::connect(entry,deadline));cancellation.add(controls[i]->fd);
                    rpc::send(controls[i]->fd,child[i],deadline,wire);probe["request_frame"]=rpc::frame_json(wire.sent_frame);
                    const auto ready=rpc::receive(controls[i]->fd,deadline,wire);
                    rpc::fields(ready,{"rpc_version","op","request_id","plan_sha256","sequence"});
                    validate_pipe_message(ready,child[i],"PIPE_BRANCH_READY",0);probe["ready_frame"]=rpc::frame_json(wire.received_frame);
                    auto receipt=rpc::receive(controls[i]->fd,deadline,wire);
                    if(receipt.at("status")!="OK" || receipt.at("request_id")!=job.at("request_id")
                        || receipt.at("plan_sha256")!=child[i].at("plan_sha256")
                        || receipt.at("request_sha256")!=hex_encode(sha256(child[i].dump())))
                        throw ConfigError("Dual pipeline entry confirmation");
                    receipt["target_control_rpc_sent_bytes"]=wire.sent;receipt["target_control_rpc_received_bytes"]=wire.received;
                    probe["complete_frame"]=rpc::frame_json(wire.received_frame);probe["request_sha256"]=receipt.at("request_sha256");
                    probe["rpc_sent_bytes"]=wire.sent;probe["rpc_received_bytes"]=wire.received;control_report[i]=std::move(probe);
                    return receipt;
                } catch(...) { cancellation.fail(std::current_exception());throw; }
            });
        }
        for(std::size_t accepted=0;accepted<active;++accepted) {
            const int fd=accept_pipeline_data(listener,control,deadline,[&]{cancellation.check();});
            accepting=std::make_unique<rpc::Socket>(fd);cancellation.add(fd);rpc::WireMetrics wire;
            const auto hello=rpc::receive(fd,deadline,wire);
            rpc::fields(hello,{"rpc_version","op","request_id","plan_sha256","sequence"});
            std::size_t i=0;
            for(;i<2;++i) if(p.branches[i].length && hello.at("plan_sha256")==child[i].at("plan_sha256")) break;
            if(i==2 || incoming[i]) throw ConfigError("Unknown/duplicate dual pipeline terminal");
            validate_pipe_message(hello,child[i],"PIPE_CONNECT",contexts[i].nodes.size());
            stream_report[i]={{"data_request_sha256",hex_encode(sha256(hello.dump()))},{"data_request_frame",rpc::frame_json(wire.received_frame)}};
            incoming[i]=std::move(accepting);const auto prepared=rpc::now_ns();
            rpc::send(fd,pipeline_message(child[i],"PIPE_READY",contexts[i].nodes.size()),deadline,wire);
            receivers[i]=std::async(std::launch::async,[&,i,fd,prepared,wire]() mutable {
                try {
                    auto receipt=receive_pipeline_target(fd,child[i],contexts[i],deadline,wire,block,stream_report[i],entered,validated,prepared,started);
                    terminal_wire[i]=wire;
                    return receipt;
                } catch(...) { cancellation.fail(std::current_exception());throw; }
            });
        }
        for(std::size_t i=0;i<2;++i) if(p.branches[i].length) {
            terminals[i]=receivers[i].get();
        }
        // Match the original ECPipe target ordering: validated ENDs -> SET/GET
        // -> completed replies back through the chains. Waiting for those
        // return receipts before SET would add an unnecessary chain round trip.
        streams_completed=rpc::now_ns();cancellation.check();
        auto write=job.at("target");write["op"]="WRITE_BLOCK";
        write["budget_ms"]=static_cast<std::uint64_t>(std::max<std::int64_t>(1,std::chrono::duration_cast<std::chrono::milliseconds>(deadline-std::chrono::steady_clock::now()).count()));
        const auto before=cache.metrics();written=execute_storage(write,c,node,cache,deadline,written_report,nullptr,&block,progress);
        written["cache_metrics"]=metrics(before,cache.metrics());report["writeback"]=written_report;
        for(const auto* key:{"items","item_counts","item_count","items_truncated"}) report[key]=written_report.at(key);
        for(std::size_t i=0;i<2;++i) if(p.branches[i].length) {
            rpc::send(incoming[i]->fd,terminals[i],deadline,terminal_wire[i]);
            stream_report[i]["data_rpc_sent_bytes"]=terminal_wire[i].sent;stream_report[i]["data_rpc_received_bytes"]=terminal_wire[i].received;
        }
        for(std::size_t i=0;i<2;++i) if(p.branches[i].length) {
            branches[i]=executions[i].get();
            if(branches[i].at("stages")!=terminals[i].at("stages")
                || branches[i].at("target_timing")!=terminals[i].at("target_timing")) throw ConfigError("Dual pipeline terminal receipt mismatch");
        }
    } catch(...) {
        const auto error=std::current_exception();cancellation.fail(error);
        for(auto& f:receivers) if(f.valid()) try { (void)f.get(); } catch(...) {}
        for(auto& f:executions) if(f.valid()) try { (void)f.get(); } catch(...) {}
        cancellation.check();
        throw;
    }
    std::uint64_t total=0;for(const auto& b:p.branches) total+=b.helpers.size()*b.length;
    Json receipt={{"status","OK"},{"rpc_version",1},{"mode","DUAL_PIPELINE"},{"axis","BOTH"},{"request_id",job.at("request_id")},
        {"node_id",node},{"decoder_node_id",node},{"target_node_id",node},{"target",rpc::coordinate_json(p.target.coordinate)},
        {"target_sha256",hex_encode(p.target.expected)},{"plan_sha256",job.at("plan_sha256")},{"dual_pipeline_protocol",rpc::dual_pipeline_protocol},
        {"branches",Json::array({branches[0],branches[1]})},{"packet_bytes",p.packet},{"writeback",written},
        {"streaming",true},{"axes_concurrent",active==2},{"target_received_payload_bytes",p.target.length},{"total_worker_payload_bytes",total},
        {"timing",{{"clock_domain",rpc::clock_domain()},{"entered_ns",entered},{"validated_ns",validated},
            {"branches_started_ns",branches_started},{"streams_completed_ns",streams_completed}}}};
    after_response=[&report,stream_report=std::move(stream_report),control_report=std::move(control_report),receipt]() mutable {
        report["receipt"]=receipt;report["branches"]=Json::array();
        for(std::size_t i=0;i<2;++i) {
            stream_report[i]["control_probe"]=std::move(control_report[i]);
            report["branches"].push_back(std::move(stream_report[i]));
        }
    };
    return receipt;
}
