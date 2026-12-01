// Validate both ECPipe receipts before acknowledging the whole block.
void dual_pipeline_receipt(const Json& reply,const Json& job,const Config& c,const EncodingBlock& target,std::size_t objects) {
    if(reply.at("mode")!="DUAL_PIPELINE" || reply.at("dual_pipeline_protocol")!=rpc::dual_pipeline_protocol
        || reply.at("status")!="OK" || reply.at("rpc_version")!=1 || reply.at("axis")!="BOTH"
        || reply.at("request_id")!=job.at("request_id") || reply.at("plan_sha256")!=job.at("plan_sha256")
        || rpc::number(reply.at("node_id"))!=target.node_id || rpc::number(reply.at("decoder_node_id"))!=target.node_id
        || rpc::number(reply.at("target_node_id"))!=target.node_id || reply.at("target")!=job.at("target").at("coordinate")
        || reply.at("target_sha256")!=hex_encode(*target.digest) || reply.at("streaming")!=true
        || reply.at("axes_concurrent")!=(rpc::number(job.at("branches")[0].at("length_bytes"))>0 && rpc::number(job.at("branches")[1].at("length_bytes"))>0)
        || !reply.at("branches").is_array() || reply.at("branches").size()!=2)
        throw RepairError(Status::IntegrityError,"DUAL_PIPELINE_RECEIPT");
    std::uint64_t total=0;
    for(std::size_t index=0;index<2;++index) {
        const auto& b=job.at("branches")[index];const auto& r=reply.at("branches")[index];
        const auto length=rpc::number(b.at("length_bytes")),offset=rpc::number(b.at("offset_bytes"));
        if(r.at("axis")!=b.at("axis") || r.at("offset_bytes")!=b.at("offset_bytes") || r.at("length_bytes")!=b.at("length_bytes"))
            throw RepairError(Status::IntegrityError,"DUAL_PIPELINE_INTERVAL");
        if(!length) {
            if(r.at("status")!="SKIPPED" || !r.at("decoder_node_id").is_null() || rpc::number(r.at("packet_count"))
                || !r.at("selected_helpers").empty() || rpc::number(r.at("target_control_rpc_sent_bytes"))
                || rpc::number(r.at("target_control_rpc_received_bytes"))) throw RepairError(Status::IntegrityError,"DUAL_PIPELINE_SKIPPED");
            continue;
        }
        const auto child=rpc::dual_pipeline_branch(job,index);
        const auto count=b.at("helpers").size(),packets=(length+rpc::number(job.at("packet_bytes"))-1)/rpc::number(job.at("packet_bytes"));
        if(r.at("status")!="OK" || r.at("mode")!="PIPELINE_INTERVAL" || r.at("pipeline_protocol")!=rpc::pipeline_protocol
            || r.at("decoder_node_id")!=b.at("decoder_node_id") || r.at("node_id")!=b.at("decoder_node_id")
            || r.at("plan_sha256")!=child.at("plan_sha256") || r.at("request_sha256")!=hex_encode(sha256(child.dump()))
            || r.at("parent_plan_sha256")!=job.at("plan_sha256") || rpc::number(r.at("branch_index"))!=index
            || rpc::number(r.at("packet_count"))!=packets || r.at("selected_helpers").size()!=count
            || r.at("stages").size()!=count || r.at("hops").size()!=count || r.at("prepare_hops").size()!=count-1)
            throw RepairError(Status::IntegrityError,"DUAL_PIPELINE_BRANCH");
        std::uint64_t sent=0,received=0;
        for(std::size_t i=0;i<count;++i) {
            const auto& h=b.at("helpers")[i];const auto& chosen=r.at("selected_helpers")[i];
            const auto& stage=r.at("stages")[i];const auto& hop=r.at("hops")[i];const auto& m=stage.at("cache_metrics");
            const auto next=i+1<count?rpc::number(b.at("helpers")[i+1].at("node_id")):target.node_id;
            if(chosen.at("node_id")!=h.at("node_id") || chosen.at("coordinate")!=h.at("coordinate") || chosen.at("role")!=h.at("role")
                || chosen.at("coefficient")!=b.at("coefficients")[i] || chosen.at("local")!=(i==0)
                || stage.at("node_id")!=h.at("node_id") || stage.at("coefficient")!=b.at("coefficients")[i]
                || stage.at("source_sha256")!=h.at("block_sha256") || rpc::number(stage.at("payload_sent_bytes"))!=length
                || rpc::number(stage.at("packets_sent"))!=packets || rpc::number(stage.at("stage_index"))!=i
                || rpc::number(m.at("get_calls"))!=(h.at("role")=="DATA"?length/c.grouping.value_bytes:1)
                || rpc::number(m.at("get_payload_bytes"))!=(h.at("role")=="DATA"?length:c.coding.parameters.chunk_bytes)
                || hop.at("from_node_id")!=h.at("node_id") || rpc::number(hop.at("to_node_id"))!=next
                || rpc::number(hop.at("payload_bytes"))!=length || rpc::number(hop.at("packet_count"))!=packets)
                throw RepairError(Status::IntegrityError,"DUAL_PIPELINE_HELPER");
            (void)rpc::digest(stage.at("source_slice_sha256"));
            sent+=rpc::number(hop.at("rpc_sent_bytes"));received+=rpc::number(hop.at("rpc_received_bytes"));
        }
        if(rpc::number(r.at("pipeline_rpc_sent_bytes"))!=sent || rpc::number(r.at("pipeline_rpc_received_bytes"))!=received
            || rpc::number(r.at("pipeline_total_payload_bytes"))!=count*length || rpc::number(r.at("interval_offset_bytes"))!=offset
            || rpc::number(r.at("interval_length_bytes"))!=length) throw RepairError(Status::IntegrityError,"DUAL_PIPELINE_LEDGER");
        total+=count*length;
    }
    const auto& w=reply.at("writeback");
    if(rpc::number(reply.at("total_worker_payload_bytes"))!=total || rpc::number(reply.at("target_received_payload_bytes"))!=c.coding.parameters.chunk_bytes
        || w.at("status")!="OK" || w.at("request_id")!=job.at("request_id") || rpc::number(w.at("node_id"))!=target.node_id
        || rpc::number(w.at("verified_objects"))!=objects || w.at("slice_sha256")!=hex_encode(*target.digest)
        || rpc::number(w.at("offset_bytes")) || rpc::number(w.at("length_bytes"))!=c.coding.parameters.chunk_bytes)
        throw RepairError(Status::IntegrityError,"DUAL_PIPELINE_WRITEBACK");
}
