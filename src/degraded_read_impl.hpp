// Included inside FoundationObjectService::Impl. This path consumes only
// previously validated metadata and actual Memcached replies, never SQL values.
DegradedReadTrace recover_degraded(const ObjectIndex& target_index,Deadline requested,Bytes& recovered) {
    DegradedReadTrace trace;
    if(!config.read.degraded_enabled) return trace;
    const auto begin=std::chrono::steady_clock::now();
    const auto deadline=std::min(requested,begin+std::chrono::milliseconds(config.read.hrkv_budget_ms));
    auto finish=[&](const char* reason) {
        trace.reason=reason;
        trace.elapsed_us=std::chrono::duration_cast<std::chrono::microseconds>(std::chrono::steady_clock::now()-begin).count();
        return trace;
    };
#ifdef HRKV_HAVE_CODEC
    const auto& coding=config.coding.parameters;
    if(!target_index.membership) return finish("NO_MEMBERSHIP");
    const auto& membership=*target_index.membership;
    const EncodingStripe* stripe=nullptr; const EncodingBlock* target_block=nullptr;
    for(const auto& s:stripes.stripes) if(s.committed)
        for(const auto& b:s.blocks) if(b.role==ChunkRole::Data && b.chunk_id==membership.chunk_id) {
            if(stripe) return finish("METADATA_INTEGRITY");
            stripe=&s; target_block=&b;
        }
    if(!stripe) return finish("NOT_COMMITTED");
    trace.stripe_id=stripe->stripe_id; trace.target=target_block->coordinate;
    trace.codec_profile_digest=stripe->profile_digest;
    trace.offset_bytes=membership.offset_bytes; trace.length_bytes=target_index.value_length_bytes;
    const auto target_group=groups.find(membership.chunk_id);
    if(!index_valid(target_index) || membership.chunk_generation!=1 || !target_block->digest
        || target_group==groups.end() || target_group->second.index.state!=ChunkState::Sealed
        || target_group->second.index.location.actual_node!=target_block->node_id
        || target_index.location.actual_node!=target_block->node_id
        || target_group->second.index.padded_chunk_digest!=*target_block->digest
        || trace.offset_bytes>coding.chunk_bytes || trace.length_bytes>coding.chunk_bytes-trace.offset_bytes)
        return finish("METADATA_INTEGRITY");
    const auto member=std::find_if(target_group->second.index.members.begin(),target_group->second.index.members.end(),
        [&](const auto& m){return m.key_digest==target_index.key_digest;});
    if(member==target_group->second.index.members.end() || member->object_version!=target_index.object_version
        || member->offset_bytes!=trace.offset_bytes || member->length_bytes!=trace.length_bytes)
        return finish("METADATA_INTEGRITY");
    if(!remaining(deadline)) return finish("BUDGET_EXHAUSTED");
    try {
        JerasureCodec codec;
        if(codec.profile(coding).digest!=stripe->profile_digest) return finish("PROFILE_MISMATCH");
        std::vector<RepairAxis> axes;
        if(config.read.hrkv_policy=="column_first") axes={RepairAxis::Column,RepairAxis::Row};
        else if(config.read.hrkv_policy=="row_first") axes={RepairAxis::Row,RepairAxis::Column};
        else if(config.read.hrkv_policy=="column_only") axes={RepairAxis::Column};
        else if(config.read.hrkv_policy=="row_only") axes={RepairAxis::Row};
        else return finish("BAD_POLICY");
        trace.attempted=true;
        // All actual payload/socket accounting is captured around the GET,
        // including partial and subsequently rejected replies.
        auto get_item=[&](const EncodingBlock& block,const std::string& key,
                          std::optional<Digest> digest,std::uint64_t expected_bytes,
                          const Digest& expected_digest,HelperProbe& probe) {
            CacheRead reply;
            if(!remaining(deadline)) { probe.outcome="BUDGET_EXHAUSTED"; return reply; }
            if(trace.helper_gets>=config.read.hrkv_max_helper_gets) { probe.outcome="GET_LIMIT"; return reply; }
            ++trace.helper_gets;
            const auto before=cache_metrics_now(); const auto started=std::chrono::steady_clock::now();
            reply=cache.get(block.node_id,key,deadline); const auto after=cache_metrics_now();
            ReadItem item;
            item.internal_key=key; item.object_digest=digest; item.outcome=cache_result_name(reply.result);
            item.expected_value_bytes=expected_bytes; item.expected_value_digest=expected_digest;
            if(reply.result==CacheResult::Hit) {
                item.actual_value_digest=sha256(reply.value);
                item.outcome=reply.value.size()==expected_bytes && *item.actual_value_digest==expected_digest ? "VERIFIED" : "CORRUPT";
                if(item.outcome=="CORRUPT") probe.outcome="CORRUPT";
            }
            item.payload_received_bytes=after.get_payload_received_bytes-before.get_payload_received_bytes;
            item.socket_sent_bytes=after.socket_sent_bytes-before.socket_sent_bytes;
            item.socket_received_bytes=after.socket_received_bytes-before.socket_received_bytes;
            item.elapsed_us=std::chrono::duration_cast<std::chrono::microseconds>(std::chrono::steady_clock::now()-started).count();
            trace.helper_payload_received_bytes+=item.payload_received_bytes;
            trace.helper_socket_sent_bytes+=item.socket_sent_bytes; trace.helper_socket_received_bytes+=item.socket_received_bytes;
            probe.items.push_back(std::move(item));
            if(reply.result!=CacheResult::Hit) probe.outcome=cache_result_name(reply.result);
            return reply;
        };
        const auto end=trace.offset_bytes+trace.length_bytes;
        auto fetch=[&](const EncodingBlock& block,HelperProbe& probe,Bytes& slice) {
            if(!block.digest) { probe.outcome="METADATA_INTEGRITY"; return false; }
            if(block.role!=ChunkRole::Data) {
                const auto key=parity_item_key(config.dataset_id,stripe->stripe_id,block.coordinate);
                auto current=get_item(block,key,{},coding.chunk_bytes,*block.digest,probe);
                if(current.result!=CacheResult::Hit || probe.items.empty() || probe.items.back().outcome!="VERIFIED") return false;
                slice.assign(current.value.begin()+trace.offset_bytes,current.value.begin()+end);
            } else {
                const auto found=groups.find(block.chunk_id);
                if(found==groups.end()) { probe.outcome="METADATA_INTEGRITY"; return false; }
                const auto& chunk=found->second.index;
                if(chunk.state!=ChunkState::Sealed || chunk.chunk_generation!=1 || chunk.chunk_bytes!=coding.chunk_bytes
                    || chunk.location.actual_node!=block.node_id || chunk.location.location_epoch!=1
                    || chunk.padded_chunk_digest!=*block.digest) { probe.outcome="METADATA_INTEGRITY"; return false; }
                auto covered=trace.offset_bytes;
                for(const auto& extent:chunk.members) {
                    if(extent.offset_bytes>coding.chunk_bytes || extent.length_bytes>coding.chunk_bytes-extent.offset_bytes) {
                        probe.outcome="METADATA_INTEGRITY"; return false;
                    }
                    const auto start=std::max(trace.offset_bytes,extent.offset_bytes);
                    const auto stop=std::min(end,extent.offset_bytes+extent.length_bytes);
                    if(start>=stop) continue;
                    const auto object=directory.find(extent.key_digest);
                    if(start!=covered || object==directory.end()) { probe.outcome="METADATA_INTEGRITY"; return false; }
                    const auto& index=object->second;
                    if(!index_valid(index) || index.object_version!=extent.object_version || !index.membership
                        || index.membership->chunk_id!=block.chunk_id || index.membership->chunk_generation!=1
                        || index.membership->offset_bytes!=extent.offset_bytes || index.value_length_bytes!=extent.length_bytes
                        || index.location.actual_node!=block.node_id) { probe.outcome="METADATA_INTEGRITY"; return false; }
                    const auto key=object_item_key(config.dataset_id,index.key_digest,index.object_version);
                    auto current=get_item(block,key,index.key_digest,extent.length_bytes,index.value_digest,probe);
                    if(current.result!=CacheResult::Hit || probe.items.empty() || probe.items.back().outcome!="VERIFIED") return false;
                    slice.insert(slice.end(),current.value.begin()+(start-extent.offset_bytes),current.value.begin()+(stop-extent.offset_bytes));
                    covered=stop;
                }
                if(covered!=end) { probe.outcome="METADATA_INTEGRITY"; return false; }
            }
            if(slice.size()!=trace.length_bytes) { probe.outcome="METADATA_INTEGRITY"; return false; }
            probe.outcome="VERIFIED"; return true;
        };
        for(const auto axis:axes) {
            if(!remaining(deadline)) return finish("BUDGET_EXHAUSTED");
            if(trace.helper_gets>=config.read.hrkv_max_helper_gets) return finish("GET_LIMIT");
            const auto started=std::chrono::steady_clock::now();
            AxisAttempt attempt; attempt.axis=axis; attempt.required_helpers=axis==RepairAxis::Row?coding.k1:coding.k2;
            std::vector<HelperSlice> inputs;
            for(const auto& block:stripe->blocks) {
                if(block.coordinate.row==target_block->coordinate.row && block.coordinate.column==target_block->coordinate.column) continue;
                if(axis==RepairAxis::Row ? block.coordinate.row!=target_block->coordinate.row : block.coordinate.column!=target_block->coordinate.column) continue;
                if(!remaining(deadline) || trace.helper_gets>=config.read.hrkv_max_helper_gets) break;
                HelperProbe probe; probe.coordinate=block.coordinate; probe.node_id=block.node_id; probe.role=block.role;
                Bytes slice;
                if(fetch(block,probe,slice)) {
                    inputs.push_back({block.coordinate,1,trace.offset_bytes,std::move(slice)});
                    attempt.selected.push_back({block.coordinate,block.node_id,block.role,0});
                }
                attempt.probes.push_back(std::move(probe));
                if(inputs.size()==attempt.required_helpers) break;
            }
            attempt.outcome="INSUFFICIENT_HELPERS";
            if(!remaining(deadline)) attempt.outcome="BUDGET_EXHAUSTED";
            else if(inputs.size()==attempt.required_helpers) {
                const auto decoding=std::chrono::steady_clock::now();
                std::vector<BlockCoordinate> coordinates; for(const auto& input:inputs) coordinates.push_back(input.coordinate);
                const auto plan=codec.plan_decode(coding,1,axis,target_block->coordinate,trace.offset_bytes,trace.length_bytes,coordinates);
                for(std::size_t i=0;i<plan.coefficients.size();++i) attempt.selected[i].coefficient=plan.coefficients[i];
                auto value=codec.decode_interval(coding,1,axis,target_block->coordinate,trace.offset_bytes,trace.length_bytes,inputs);
                trace.decode_us+=std::chrono::duration_cast<std::chrono::microseconds>(std::chrono::steady_clock::now()-decoding).count();
                if(!remaining(deadline)) attempt.outcome="BUDGET_EXHAUSTED";
                else if(value.size()!=target_index.value_length_bytes || sha256(value)!=target_index.value_digest)
                    attempt.outcome="TARGET_CHECKSUM_MISMATCH";
                else {
                    recovered=std::move(value); trace.success=true; trace.axis=axis;
                    trace.mathematical_input_bytes=inputs.size()*trace.length_bytes; attempt.outcome="RECOVERED";
                }
            } else if(trace.helper_gets>=config.read.hrkv_max_helper_gets) attempt.outcome="GET_LIMIT";
            attempt.elapsed_us=std::chrono::duration_cast<std::chrono::microseconds>(std::chrono::steady_clock::now()-started).count();
            trace.attempts.push_back(std::move(attempt));
            if(trace.success) return finish("RECOVERED");
        }
        const auto reason=trace.attempts.empty()?"INSUFFICIENT_HELPERS":trace.attempts.back().outcome.c_str();
        return finish(reason);
    } catch(const std::exception&) {
        trace.success=false; trace.axis.reset(); trace.mathematical_input_bytes=0; recovered.clear();
        return finish("DECODE_ERROR");
    }
#else
    (void)target_index; (void)recovered; (void)deadline; return finish("CODEC_UNAVAILABLE");
#endif
}

void count_degraded(const DegradedReadTrace& trace) {
    if(trace.attempted) ++metrics.hrkv_attempts;
    if(trace.success) {
        ++metrics.degraded_reads;
        if(trace.axis==RepairAxis::Row) ++metrics.hrkv_row_reads; else ++metrics.hrkv_column_reads;
    } else if(trace.attempted) ++metrics.hrkv_failures;
    metrics.hrkv_helper_gets+=trace.helper_gets; metrics.hrkv_helper_payload_bytes+=trace.helper_payload_received_bytes;
    metrics.hrkv_helper_socket_sent_bytes+=trace.helper_socket_sent_bytes;
    metrics.hrkv_helper_socket_received_bytes+=trace.helper_socket_received_bytes;
    metrics.hrkv_mathematical_input_bytes+=trace.mathematical_input_bytes;
    metrics.hrkv_elapsed_us+=trace.elapsed_us; metrics.hrkv_decode_us+=trace.decode_us;
}

void refill(ObjectIndex& index,const Bytes& value,Deadline deadline,ReadResponse& response) {
    // A successful coded read refills only Memcached; no persistence mutation.
    if(!config.read.cache_refill_enabled || !remaining(deadline)) return;
    ++metrics.refill_attempts;
    response.cache_refilled=store_cache(index,value,deadline);
    if(response.cache_refilled) ++metrics.refills;
}
