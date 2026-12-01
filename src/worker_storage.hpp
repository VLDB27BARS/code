// Included inside worker_cli.cpp's private namespace.
using Member=rpc::MembershipMember;
// Admitted metadata remains available for this worker's lifetime. A full
// descriptor remains usable when the bounded registry has no room.
rpc::MembershipCache memberships;
NodeId membership_owner{};
struct StorageContext {
    Id128 request{},stripe{},chunk{};
    BlockCoordinate coordinate;
    ChunkRole role{};
    Digest expected{};
    std::uint64_t offset{},length{},budget{};
    std::vector<Member> extents;
};
StorageContext validate_storage(const Json& j,const Config& c,NodeId node,bool write,bool allow_member_commit=false,bool allow_interval_members=false) {
    rpc::fields(j,{"rpc_version","op","request_id","dataset_id","stripe_id","stripe_generation","profile_sha256",
        "node_id","location_epoch","coordinate","chunk_id","block_sha256","role","offset_bytes","length_bytes","budget_ms","members"});
    if(j.at("op")!=(write?"WRITE_BLOCK":"READ_INTERVAL")) throw ConfigError("Unknown storage operation");
    StorageContext s;
    s.request=parse_id128(j.at("request_id").get<std::string>()); s.stripe=parse_id128(j.at("stripe_id").get<std::string>());
    s.chunk=parse_id128(j.at("chunk_id").get<std::string>());
    if(rpc::number(j.at("rpc_version"))!=1 || parse_id128(j.at("dataset_id").get<std::string>())!=c.dataset_id
        || rpc::number(j.at("node_id"))!=node || rpc::number(j.at("stripe_generation"))!=1 || rpc::number(j.at("location_epoch"))!=1)
        throw ConfigError("Worker context mismatch");
    if(!std::any_of(c.nodes.begin(),c.nodes.end(),[&](const auto& n){return n.id==node && n.role==NodeRole::Active;}))
        throw ConfigError("Worker inactive node");
    const auto& coding=c.coding.parameters; s.coordinate=rpc::coordinate(j.at("coordinate"));
    s.role=hrkv_block_role(coding,s.coordinate); s.expected=rpc::digest(j.at("block_sha256"));
    if(j.at("role")!=rpc::role_name(s.role) || rpc::digest(j.at("profile_sha256"))!=JerasureCodec{}.profile(coding).digest
        || (s.role!=ChunkRole::Data && s.chunk!=encoding_parity_id(c.dataset_id,s.stripe,s.coordinate)))
        throw ConfigError("Worker block/profile mismatch");
    s.offset=rpc::number(j.at("offset_bytes"),coding.chunk_bytes); s.length=rpc::number(j.at("length_bytes"),coding.chunk_bytes);
    s.budget=rpc::number(j.at("budget_ms"),max_repair_budget_ms);
    if(!s.length || s.length>coding.chunk_bytes-s.offset || !s.budget || (write && (s.offset || s.length!=coding.chunk_bytes || s.role!=ChunkRole::Data)))
        throw ConfigError("Worker interval/write bounds");
    const auto& members=j.at("members");
    if(allow_member_commit && members.is_object() && members.value("format",std::string())=="sha256-v1") {
        rpc::fields(members,{"format","sha256"}); (void)rpc::digest(members.at("sha256"));
        return s;
    }
    if(members.is_object() && members.value("format",std::string())=="sha256-v1") {
        rpc::fields(members,{"format","sha256"}); (void)rpc::digest(members.at("sha256"));
        if(s.role!=ChunkRole::Data || node!=membership_owner) throw ConfigError("Worker membership reference scope");
        const auto found=memberships.get(rpc::membership_key(j));
        if(!found) throw rpc::MissingMembers("Worker membership reference missing");
        if(found->interval && (write || !allow_interval_members))
            throw ConfigError("Worker interval membership reference");
        s.extents=found->extents;
        return s;
    }
    const bool interval_members=allow_interval_members && members.is_object() && members.value("format",std::string())=="fixed-interval-v1";
    if(interval_members && (write || s.role!=ChunkRole::Data || s.offset%c.grouping.value_bytes || s.length%c.grouping.value_bytes))
        throw ConfigError("Worker interval members bounds");
    std::set<Digest> unique; std::uint64_t covered=interval_members?s.offset:0;
    const auto append=[&](Member v) {
        if(v.offset!=covered || v.length!=c.grouping.value_bytes
            || v.length>coding.chunk_bytes-covered || !unique.insert(v.key).second) throw ConfigError("Worker member coverage");
        covered+=v.length; s.extents.push_back(v);
    };
    if(members.is_array()) {
        if(members.size()>max_chunk_members) throw ConfigError("Worker members limit");
        s.extents.reserve(members.size());
        for(const auto& m:members) {
            rpc::fields(m,{"key_digest","object_version","offset_bytes","length_bytes","value_sha256"});
            if(rpc::number(m.at("object_version"))!=1) throw ConfigError("Worker object version");
            append({rpc::digest(m.at("key_digest")),rpc::digest(m.at("value_sha256")),
                rpc::number(m.at("offset_bytes")),rpc::number(m.at("length_bytes"))});
        }
    } else {
        // Fixed v1 objects have implicit version/offset/length. Bind every key
        // and value SHA in compact 64-byte records rather than huge JSON arrays.
        rpc::fields(members,{"format","count","records_b64"});
        const auto count=rpc::number(members.at("count"),max_chunk_members);
        if(s.role!=ChunkRole::Data || (members.at("format")!="fixed-v1" && !interval_members)
            || !count || count!=(interval_members?s.length:coding.chunk_bytes)/c.grouping.value_bytes) throw ConfigError("Worker packed members context");
        const auto& encoded=members.at("records_b64").get_ref<const std::string&>();
        if(encoded.size()!=((count*64+2)/3)*4) throw ConfigError("Worker packed members size");
        const auto raw=base64_decode(encoded);
        if(raw.size()!=count*64) throw ConfigError("Worker packed members size");
        s.extents.reserve(count);
        for(std::size_t i=0;i<count;++i) {
            Member v; std::copy_n(raw.begin()+i*64,32,v.key.begin());
            std::copy_n(raw.begin()+i*64+32,32,v.value_digest.begin());
            v.offset=(interval_members?s.offset:0)+i*c.grouping.value_bytes; v.length=c.grouping.value_bytes; append(v);
        }
    }
    if((s.role==ChunkRole::Data && covered!=(interval_members?s.offset+s.length:coding.chunk_bytes)) || (s.role!=ChunkRole::Data && !s.extents.empty()))
        throw ConfigError("Worker representation mismatch");
    if(s.role==ChunkRole::Data && node==membership_owner) {
        (void)memberships.admit(rpc::membership_key(j),s.extents,interval_members);
    }
    return s;
}
void record_item(Json& report,Json item,bool failed=false) {
    const auto operation=item.at("operation").get<std::string>();
    auto& counts=report["item_counts"];
    if(!counts.is_object()) counts=Json::object();
    const auto count=counts.value(operation,std::uint64_t(0))+1; counts[operation]=count;
    report["item_count"]=report.value("item_count",std::uint64_t(0))+1;
    if(count<=diagnostic_items_per_operation || failed) report["items"].push_back(std::move(item));
    report["items_truncated"]=report.at("item_count").get<std::uint64_t>()>report.at("items").size();
}
// Fetch only the members needed through the caller's current packet/interval.
// The last object can straddle packets; callers retain it until consumed. A
// batch's I/O duration is charged once, never once per returned object.
class WorkerMemberReader {
    const Config& config_; NodeId node_; MemcachedStore& cache_;
    const std::vector<Member>& members_; Deadline deadline_; Json& report_;
    std::uint64_t base_ns_; std::uint64_t& io_ns_;
    std::uint64_t completed_ns_{};
    std::vector<CacheRead> pending_; std::size_t begin_{},cursor_{};
public:
    WorkerMemberReader(const Config& config,NodeId node,MemcachedStore& cache,const std::vector<Member>& members,
                       Deadline deadline,Json& report,std::uint64_t base_ns,std::uint64_t& io_ns)
        :config_(config),node_(node),cache_(cache),members_(members),deadline_(deadline),report_(report),base_ns_(base_ns),io_ns_(io_ns) {}
    Bytes next(std::size_t index,std::uint64_t through) {
        if(cursor_==pending_.size()) {
            begin_=index; cursor_=0; std::vector<std::string> keys; std::size_t bytes=0;
            for(auto i=index;i<members_.size() && members_[i].offset<through && keys.size()<cache_batch_items;++i) {
                const auto& m=members_[i];
                if(!keys.empty() && m.length>cache_batch_bytes-std::min(bytes,cache_batch_bytes)) break;
                keys.push_back(object_item_key(config_.dataset_id,m.key,1)); bytes+=m.length;
            }
            if(keys.empty()) throw ConfigError("Empty member batch");
            const auto began=rpc::now_ns(); pending_=cache_.get_many(node_,keys,deadline_); const auto ended=rpc::now_ns();
            completed_ns_=ended;
            io_ns_+=ended-began;
            for(std::size_t i=0;i<pending_.size();++i) {
                const auto& value=pending_[i]; const auto& m=members_[index+i];
                const auto actual=value.result==CacheResult::Hit?sha256(value.value):Digest{};
                const bool valid=value.result==CacheResult::Hit && value.value.size()==m.length && actual==m.value_digest;
                Json item={{"internal_key",keys[i]},{"operation","GET"},{"result",cache_result_name(value.result)},
                    {"verified",valid},{"expected_sha256",hex_encode(m.value_digest)},
                    {"actual_sha256",value.result==CacheResult::Hit?Json(hex_encode(actual)):Json(nullptr)},
                    {"payload_bytes",value.returned_value_bytes},{"read_io_ns",i==0?ended-began:0},
                    {"batch_objects",i==0?pending_.size():0},{"start_us",(began-base_ns_)/1000},{"end_us",(ended-base_ns_)/1000}};
                report_["last_item"]=item; record_item(report_,std::move(item),!valid);
                if(!valid) throw std::runtime_error(value.result==CacheResult::Hit?"HELPER_CHECKSUM_MISMATCH":
                    value.result==CacheResult::Miss?"HELPER_MISSING":"CACHE_UNAVAILABLE");
            }
        }
        if(index!=begin_+cursor_) throw ConfigError("Nonsequential member batch");
        return std::move(pending_.at(cursor_++).value);
    }
    std::uint64_t completed_ns() const { return completed_ns_; }
};
Json execute_storage(const Json& j,const Config& c,NodeId node,MemcachedStore& cache,Deadline limit,Json& report,
                     Bytes* output=nullptr,const Bytes* input=nullptr,const rpc::Progress& progress={}) {
    Json timing={{"clock_domain",rpc::clock_domain()},{"started_ns",rpc::now_ns()},{"read_io_ns",0}};
    const bool write=j.at("op")=="WRITE_BLOCK"; const auto s=validate_storage(j,c,node,write);
    if((write && (!input || output)) || (!write && (!output || input))) throw ConfigError("Storage binary payload direction");
    const auto& coding=c.coding.parameters;
    const auto deadline=std::min(limit,std::chrono::steady_clock::now()+std::chrono::milliseconds(s.budget));
    report["request_id"]=hex_encode(s.request); report["op"]=j.at("op"); report["coordinate"]=rpc::coordinate_json(s.coordinate);
    report["offset_bytes"]=s.offset; report["length_bytes"]=s.length; report["items"]=Json::array();
    auto get=[&](const std::string& key,std::uint64_t size,const Digest& hash) {
        const auto before=cache.metrics(); const auto began=rpc::now_ns(); auto value=cache.get(node,key,deadline); const auto ended=rpc::now_ns(); const auto after=cache.metrics();
        timing["read_io_ns"]=timing.at("read_io_ns").get<std::uint64_t>()+ended-began;
        const auto actual=value.result==CacheResult::Hit?sha256(value.value):Digest{};
        const bool valid=value.result==CacheResult::Hit && value.value.size()==size && actual==hash;
        record_item(report,{{"internal_key",key},{"operation","GET"},{"result",cache_result_name(value.result)},
            {"verified",valid},{"expected_sha256",hex_encode(hash)},{"actual_sha256",value.result==CacheResult::Hit?Json(hex_encode(actual)):Json(nullptr)},
            {"payload_bytes",after.get_payload_received_bytes-before.get_payload_received_bytes},{"read_io_ns",ended-began}},!valid);
        if(!valid) throw std::runtime_error(value.result==CacheResult::Hit?"HELPER_CHECKSUM_MISMATCH":value.result==CacheResult::Miss?"HELPER_MISSING":"CACHE_UNAVAILABLE");
        return std::move(value.value);
    };
    Bytes result;
    if(write) {
        const auto& block=*input;
        const auto checking=rpc::now_ns();
        if(block.size()!=coding.chunk_bytes || sha256(block)!=s.expected) throw std::runtime_error("TARGET_CHECKSUM_MISMATCH");
        for(const auto& m:s.extents) if(sha256(std::string_view(reinterpret_cast<const char*>(block.data()+m.offset),m.length))!=m.value_digest)
            throw std::runtime_error("TARGET_MEMBER_CHECKSUM_MISMATCH");
        timing["content_check_ns"]=rpc::now_ns()-checking; timing["write_started_ns"]=rpc::now_ns();
        std::vector<CacheSetItem> items; items.reserve(s.extents.size());
        for(const auto& m:s.extents) items.push_back({object_item_key(c.dataset_id,m.key,1),
            std::string_view(reinterpret_cast<const char*>(block.data()+m.offset),m.length)});
        const auto outcomes=cache.set_many(node,items,deadline);
        // Check every response before publishing completion; failed or partial
        // SET windows must never generate a successful completion event.
        for(std::size_t i=0;i<outcomes.size();++i) if(outcomes[i]!=CacheResult::Stored) {
            record_item(report,{{"internal_key",items.at(i).key},{"operation","SET"},{"result",cache_result_name(outcomes[i])}},true);
            throw std::runtime_error("WRITEBACK_FAILED");
        }
        if(outcomes.size()!=items.size()) throw std::runtime_error("WRITEBACK_INCOMPLETE");
        timing["write_completed_ns"]=rpc::now_ns();
        timing["write_ns"]=timing.at("write_completed_ns").get<std::uint64_t>()-timing.at("write_started_ns").get<std::uint64_t>();
        if(progress) {
            timing["set_notice_started_ns"]=rpc::now_ns();
            progress({{"rpc_version",1},{"op","SET_COMPLETE"},{"completion_protocol",rpc::completion_protocol},
                {"request_id",j.at("request_id")},{"dataset_id",j.at("dataset_id")},{"target_node_id",node},
                {"target_sha256",j.at("block_sha256")},{"stored_objects",s.extents.size()},
                {"clock_domain",rpc::clock_domain()},{"write_completed_ns",timing.at("write_completed_ns")}});
            timing["set_notice_completed_ns"]=rpc::now_ns();
        }
        for(std::size_t i=0;i<outcomes.size();++i) {
            record_item(report,{{"internal_key",items[i].key},{"operation","SET"},{"result",cache_result_name(outcomes[i])}},outcomes[i]!=CacheResult::Stored);
            if(outcomes[i]!=CacheResult::Stored) throw std::runtime_error("WRITEBACK_FAILED");
        }
        timing["verify_started_ns"]=rpc::now_ns();
        std::uint64_t io_ns=0;
        WorkerMemberReader reader(c,node,cache,s.extents,deadline,report,rpc::number(timing.at("started_ns")),io_ns);
        for(std::size_t i=0;i<s.extents.size();++i) (void)reader.next(i,coding.chunk_bytes);
        timing["read_io_ns"]=io_ns;
    } else if(s.role!=ChunkRole::Data) {
        auto value=get(parity_item_key(c.dataset_id,s.stripe,s.coordinate),coding.chunk_bytes,s.expected);
        if(!s.offset && s.length==coding.chunk_bytes) result=std::move(value);
        else result.assign(value.begin()+s.offset,value.begin()+s.offset+s.length);
    } else {
        result.reserve(s.length);
        std::uint64_t io_ns=0;
        WorkerMemberReader reader(c,node,cache,s.extents,deadline,report,rpc::number(timing.at("started_ns")),io_ns);
        for(std::size_t i=0;i<s.extents.size();++i) {
            const auto& m=s.extents[i];
            const auto start=std::max(s.offset,m.offset),end=std::min(s.offset+s.length,m.offset+m.length);
            if(start>=end) continue;
            const auto value=reader.next(i,s.offset+s.length);
            result.insert(result.end(),value.begin()+start-m.offset,value.begin()+end-m.offset);
        }
        timing["read_io_ns"]=io_ns;
    }
    // A full parity item was already checked by GET. Writes were checked
    // before any SET, then every object was read back and checked individually.
    auto digest=s.expected;
    if(!write) {
        if(result.size()!=s.length) throw std::runtime_error("BLOCK_CHECKSUM_MISMATCH");
        if(s.role==ChunkRole::Data || s.offset || s.length!=coding.chunk_bytes) digest=sha256(result);
        if(!s.offset && s.length==coding.chunk_bytes && digest!=s.expected) throw std::runtime_error("BLOCK_CHECKSUM_MISMATCH");
    }
    report["slice_sha256"]=hex_encode(digest);
    timing["completed_ns"]=rpc::now_ns();
    if(write) { timing["verify_completed_ns"]=timing.at("completed_ns"); timing["verify_ns"]=timing.at("verify_completed_ns").get<std::uint64_t>()-timing.at("verify_started_ns").get<std::uint64_t>(); }
    report["timing"]=timing;
    Json response={{"rpc_version",1},{"request_id",hex_encode(s.request)},{"node_id",node},{"status","OK"},
        {"request_sha256",hex_encode(sha256(j.dump()))},{"slice_sha256",hex_encode(digest)},
        {"offset_bytes",s.offset},{"length_bytes",s.length},{"verified_objects",write?s.extents.size():0},{"timing",timing},
        {"item_count",report.value("item_count",std::uint64_t(0))},
        {"item_counts",report.value("item_counts",Json::object())},{"items_truncated",report.value("items_truncated",false)}};
    if(output) *output=std::move(result);
    return response;
}
