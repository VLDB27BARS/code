#include "worker_rpc.hpp"
#include <arpa/inet.h>
#include <algorithm>
#include <cerrno>
#include <exception>
#include <fcntl.h>
#include <fstream>
#include <future>
#include <mutex>
#include <netinet/tcp.h>
#include <poll.h>
#include <random>
#include <set>
#include <sys/socket.h>
#include <sys/uio.h>
#include <unistd.h>
#include <vector>

namespace hrkv::worker_rpc {
namespace { std::string expanded_cooperative_key(const std::string&); }
std::uint64_t now_ns() {
    return std::chrono::duration_cast<std::chrono::nanoseconds>(std::chrono::steady_clock::now().time_since_epoch()).count();
}
const std::string& clock_domain() {
    static const std::string domain=[] { std::ifstream f("/proc/sys/kernel/random/boot_id"); std::string id; std::getline(f,id); return id.empty()?"unavailable":"linux-monotonic:"+id; }();
    return domain;
}
Json frame_json(const FrameMetrics& f) {
    return {{"clock_domain",clock_domain()},{"first_ns",f.first_ns},{"last_ns",f.last_ns},
        {"bytes",f.bytes},{"payload_bytes",f.payload_bytes},{"metadata_bytes",f.metadata_bytes},
        {"wire_format",wire_format}};
}
Socket::~Socket() { if(fd>=0) ::close(fd); }
Json parse(const std::string& text,bool compact) {
    std::vector<std::set<std::string>> keys;
    auto callback=[&](int depth,Json::parse_event_t event,Json& v) {
        if(depth>16) throw ConfigError("RPC JSON depth");
        if(event==Json::parse_event_t::object_start) keys.emplace_back();
        if(event==Json::parse_event_t::key) {
            auto& key=v.get_ref<std::string&>();
            if(!keys.back().insert(key).second) throw ConfigError("Duplicate RPC field");
        }
        if(event==Json::parse_event_t::object_end) {
            if(compact && depth>=1) {
                auto& object=v.get_ref<Json::object_t&>();
                std::vector<Json::object_t::node_type> renamed;
                for(auto it=object.begin();it!=object.end();) {
                    if(it->first.empty() || it->first[0]!='@') { ++it; continue; }
                    auto previous=it++; auto node=object.extract(previous);
                    node.key()=expanded_cooperative_key(node.key()); renamed.push_back(std::move(node));
                }
                for(auto& node:renamed) if(!object.insert(std::move(node)).inserted) throw ConfigError("Duplicate cooperative field");
            }
            keys.pop_back();
        }
        return true;
    };
    return Json::parse(text,callback);
}
void fields(const Json& j,std::initializer_list<const char*> names) {
    if(!j.is_object() || j.size()!=names.size()) throw ConfigError("RPC missing/unknown fields");
    for(auto n:names) if(!j.contains(n)) throw ConfigError("RPC missing field");
}
std::uint64_t number(const Json& j,std::uint64_t maximum) {
    if(!j.is_number_unsigned() || j.get<std::uint64_t>()>maximum) throw ConfigError("RPC unsigned number required");
    return j.get<std::uint64_t>();
}
Digest digest(const Json& j) {
    auto v=hex_decode(j.get<std::string>()); if(v.size()!=32) throw ConfigError("RPC SHA256 length");
    Digest d{}; std::copy(v.begin(),v.end(),d.begin()); return d;
}
BlockCoordinate coordinate(const Json& j) {
    fields(j,{"row","column"});
    return {static_cast<std::uint32_t>(number(j.at("row"),UINT32_MAX)),static_cast<std::uint32_t>(number(j.at("column"),UINT32_MAX))};
}
Json coordinate_json(BlockCoordinate c) { return {{"row",c.row},{"column",c.column}}; }
const char* role_name(ChunkRole r) {
    return r==ChunkRole::Data?"DATA":r==ChunkRole::RowParity?"ROW_PARITY":r==ChunkRole::ColumnParity?"COLUMN_PARITY":"CROSS_PARITY";
}
Json membership_reference(const Json& members) {
    if(members.is_object() && members.value("format",std::string())=="sha256-v1") {
        fields(members,{"format","sha256"}); (void)digest(members.at("sha256"));
        return members;
    }
    return {{"format","sha256-v1"},{"sha256",hex_encode(sha256(members.dump()))}};
}
std::string membership_key(const Json& descriptor) {
    Json identity=Json::object();
    for(const auto name:{"dataset_id","stripe_id","stripe_generation","profile_sha256","node_id",
                        "location_epoch","coordinate","chunk_id","block_sha256","role","offset_bytes","length_bytes"})
        identity[name]=descriptor.at(name);
    identity["members"]=membership_reference(descriptor.at("members"));
    return hex_encode(sha256(identity.dump()));
}
Json pipeline_manifest(const Json& job) {
    auto plan=job;
    auto commit=[](Json& block) {
        auto& members=block.at("members");
        members=membership_reference(members);
    };
    commit(plan.at("target"));
    for(auto& helper:plan.at("helpers")) commit(helper);
    return plan;
}
Json cooperative_manifest(const Json& job) {
    auto plan=job;
    auto commit=[](Json& block) {
        auto& members=block.at("members");
        // Parity has no members. Keep its empty array rather than enlarging it.
        if(block.at("role")!="DATA") return;
        members=membership_reference(members);
    };
    commit(plan.at("target"));
    for(auto& branch:plan.at("branches")) for(auto& helper:branch.at("helpers")) commit(helper);
    return plan;
}
namespace {
const std::vector<std::string>& cooperative_keys() {
    static const std::vector<std::string> keys={
#define HRKV_WIRE_FIELD(name) name,
#include "cooperative_wire_fields.inc"
#undef HRKV_WIRE_FIELD
    };
    return keys;
}
const std::map<std::string,std::string>& cooperative_names() {
    static const std::map<std::string,std::string> names=[] {
        std::map<std::string,std::string> result; const auto& keys=cooperative_keys();
        for(std::size_t i=0;i<keys.size();++i) result.emplace(keys[i],"@"+std::to_string(i));
        return result;
    }();
    return names;
}
std::string expanded_cooperative_key(const std::string& key) {
    if(key.size()>1 && key[1]=='@') return key.substr(1);
    const auto digits=key.substr(1);
    if(digits.empty() || digits.size()>3 || digits.find_first_not_of("0123456789")!=std::string::npos)
        throw ConfigError("Cooperative compact key");
    const auto index=std::stoul(digits);
    if(index>=cooperative_keys().size() || digits!=std::to_string(index)) throw ConfigError("Cooperative compact key");
    return cooperative_keys()[index];
}
std::string compact_cooperative_dump(const Json& value) {
    // Scan the serializer's valid JSON once. Only quoted tokens immediately
    // followed by ':' are object keys; string values and binary payloads are
    // never rewritten. Avoid constructing a second complete JSON tree.
    const auto raw=value.dump();
    std::string out; out.reserve(raw.size()+48); out="{\"compact_cooperative\":3,\"message\":";
    for(std::size_t i=0;i<raw.size();) {
        if(raw[i]!='\"') { out+=raw[i++]; continue; }
        const auto start=i++; bool escaped=false;
        while(raw[i]!='\"') { if(raw[i]=='\\') { escaped=true; i+=2; } else ++i; }
        const auto end=++i;
        if(i<raw.size() && raw[i]==':') {
            auto key=escaped?Json::parse(raw.substr(start,end-start)).get<std::string>():raw.substr(start+1,end-start-2);
            const auto found=cooperative_names().find(key);
            if(found!=cooperative_names().end()) { out+='\"'; out+=found->second; out+='\"'; }
            else if(!key.empty() && key[0]=='@') out+=Json("@"+key).dump();
            else out.append(raw,start,end-start);
        } else out.append(raw,start,end-start);
    }
    out+='}'; return out;
}
Json remap_cooperative_keys(const Json& value,bool expand) {
    if(value.is_array()) {
        Json result=Json::array();
        for(const auto& item:value) result.push_back(remap_cooperative_keys(item,expand));
        return result;
    }
    if(!value.is_object()) return value;
    Json result=Json::object();
    for(auto it=value.begin();it!=value.end();++it) {
        auto key=it.key();
        if(expand && key.size() && key[0]=='@') {
            key=expanded_cooperative_key(key);
        } else if(!expand) {
            const auto found=cooperative_names().find(key);
            if(found!=cooperative_names().end()) key=found->second;
            else if(key.size() && key[0]=='@') key="@"+key;
        }
        if(result.contains(key)) throw ConfigError("Duplicate cooperative field");
        result[key]=remap_cooperative_keys(it.value(),expand);
    }
    return result;
}
}
Json compact_cooperative_json(const Json& value) {
    return {{"compact_cooperative",3},{"message",remap_cooperative_keys(value,false)}};
}
Json expand_cooperative_json(const Json& value) {
    fields(value,{"compact_cooperative","message"});
    if(value.at("compact_cooperative")!=3) throw ConfigError("Cooperative compact version");
    return remap_cooperative_keys(value.at("message"),true);
}
Digest plan_digest(const Json& job) {
    auto plan=job.value("pipeline_protocol",std::string())==pipeline_protocol?pipeline_manifest(job):
        (job.value("cooperative_protocol",std::string())==cooperative_protocol ||
         job.value("cooperative_protocol",std::string())=="scoped-stream-v2" ||
         job.value("cooperative_protocol",std::string())=="scoped-stream-v1" ||
         job.value("dual_pipeline_protocol",std::string())==dual_pipeline_protocol)?cooperative_manifest(job):job;
    plan.erase("plan_sha256"); plan.erase("budget_ms");
    plan.at("target").erase("budget_ms");
    if(plan.contains("helpers")) for(auto& helper:plan.at("helpers")) helper.erase("budget_ms");
    if(plan.contains("branches")) for(auto& branch:plan.at("branches"))
        for(auto& helper:branch.at("helpers")) helper.erase("budget_ms");
    return sha256(plan.dump());
}
Json dual_pipeline_branch(const Json& job,std::size_t index) {
    const auto& branch=job.at("branches").at(index);
    Json child={{"rpc_version",std::uint64_t(1)},{"op","REPAIR_PIPELINE_INTERVAL"},{"request_id",job.at("request_id")},
        {"dataset_id",job.at("dataset_id")},{"decoder_node_id",branch.at("decoder_node_id")},{"axis",branch.at("axis")},
        {"target",job.at("target")},{"helpers",branch.at("helpers")},{"coefficients",branch.at("coefficients")},
        {"packet_bytes",job.at("packet_bytes")},{"budget_ms",job.at("budget_ms")},{"plan_sha256",""},
        {"pipeline_protocol",pipeline_protocol},{"interval_offset_bytes",branch.at("offset_bytes")},
        {"interval_length_bytes",branch.at("length_bytes")},{"parent_plan_sha256",job.at("plan_sha256")},
        {"branch_index",index}};
    // Only the target uses its complete member list; chain entries forward
    // each helper's own interval metadata just as the single-axis pipeline does.
    child["target"]["members"]=pipeline_manifest(child).at("target").at("members");
    child["plan_sha256"]=hex_encode(plan_digest(child));
    return child;
}
Json without_payload(const Json& value) {
    if(value.is_object()) {
        Json out=Json::object();
        for(auto it=value.begin();it!=value.end();++it)
            if(it.key()!="value_b64" && it.key()!="accumulator_b64") out[it.key()]=without_payload(it.value());
        return out;
    }
    if(value.is_array()) { Json out=Json::array(); for(const auto& v:value) out.push_back(without_payload(v)); return out; }
    return value;
}
namespace {
sockaddr_in address(const std::string& host,std::uint16_t port) {
    sockaddr_in addr{}; addr.sin_family=AF_INET; addr.sin_port=htons(port);
    if(!port || inet_pton(AF_INET,host.c_str(),&addr.sin_addr)!=1) throw ConfigError("Worker endpoint requires numeric IPv4 and nonzero port");
    return addr;
}
void ready(int fd,short event,Deadline deadline) {
    for(;;) {
        const auto remaining=std::chrono::duration_cast<std::chrono::milliseconds>(deadline-std::chrono::steady_clock::now()).count();
        if(remaining<=0) throw std::runtime_error("WORKER_TIMEOUT");
        pollfd p{fd,event,0}; const int result=::poll(&p,1,static_cast<int>(std::min<std::int64_t>(remaining,INT32_MAX)));
        if(result<0 && errno==EINTR) continue;
        if(result<=0) throw std::runtime_error("WORKER_TIMEOUT");
        if(p.revents & event) return;
        throw std::runtime_error("WORKER_UNAVAILABLE");
    }
}
void transfer(int fd,void* data,std::size_t bytes,bool write,Deadline deadline,WireMetrics& m) {
    auto* p=static_cast<char*>(data);
    while(bytes) {
        if(std::chrono::steady_clock::now()>=deadline) throw std::runtime_error("WORKER_TIMEOUT");
        const auto began=now_ns();
        auto count=write ? ::send(fd,p,bytes,MSG_NOSIGNAL) : ::recv(fd,p,bytes,0);
        if(count<0 && errno==EINTR) continue;
        if(count<0 && (errno==EAGAIN || errno==EWOULDBLOCK)) { ready(fd,write?POLLOUT:POLLIN,deadline); continue; }
        if(count<=0) throw std::runtime_error("WORKER_UNAVAILABLE");
        (write?m.sent:m.received)+=static_cast<std::uint64_t>(count);
        auto& frame=write?m.sent_frame:m.received_frame;
        if(!frame.bytes) frame.first_ns=write?began:now_ns();
        frame.last_ns=now_ns(); frame.bytes+=count;
        p+=count; bytes-=static_cast<std::size_t>(count);
    }
}
// Submit header, metadata and the caller-owned payload together. No Base64,
// whole-frame concatenation, or separate tiny header packet is required.
void send_parts(int fd,iovec* parts,std::size_t count,Deadline deadline,WireMetrics& m) {
    std::size_t next=0;
    while(next<count) {
        while(next<count && !parts[next].iov_len) ++next;
        if(next==count) break;
        if(std::chrono::steady_clock::now()>=deadline) throw std::runtime_error("WORKER_TIMEOUT");
        msghdr message{}; message.msg_iov=parts+next; message.msg_iovlen=count-next;
        const auto began=now_ns(); const auto written=::sendmsg(fd,&message,MSG_NOSIGNAL);
        if(written<0 && errno==EINTR) continue;
        if(written<0 && (errno==EAGAIN || errno==EWOULDBLOCK)) { ready(fd,POLLOUT,deadline); continue; }
        if(written<=0) throw std::runtime_error("WORKER_UNAVAILABLE");
        if(!m.sent_frame.bytes) m.sent_frame.first_ns=began;
        m.sent_frame.last_ns=now_ns(); m.sent_frame.bytes+=written; m.sent+=written;
        auto remaining=static_cast<std::size_t>(written);
        while(remaining) {
            const auto amount=std::min(remaining,parts[next].iov_len);
            parts[next].iov_base=static_cast<char*>(parts[next].iov_base)+amount;
            parts[next].iov_len-=amount; remaining-=amount;
            if(!parts[next].iov_len) ++next;
        }
    }
}
}
Settings load_settings(const std::filesystem::path& path,const Config& c) {
    std::ifstream f(path); if(!f) throw ConfigError("Cannot open worker map");
    std::string text((std::istreambuf_iterator<char>(f)),{});
    if(text.size()>frame_limit) throw ConfigError("Worker map too large");
    auto j=parse(text); fields(j,{"format_version","dataset_id","rpc_timeout_ms","repair_timeout_ms","workers"});
    if(number(j.at("format_version"))!=1 || parse_id128(j.at("dataset_id").get<std::string>())!=c.dataset_id)
        throw ConfigError("Worker map dataset/version mismatch");
    Settings s; s.rpc_timeout_ms=number(j.at("rpc_timeout_ms"),max_repair_budget_ms); s.repair_timeout_ms=number(j.at("repair_timeout_ms"),max_repair_budget_ms);
    if(!s.rpc_timeout_ms || !s.repair_timeout_ms || s.rpc_timeout_ms>s.repair_timeout_ms) throw ConfigError("Worker budgets invalid");
    const auto& workers=j.at("workers"); if(!workers.is_array() || workers.size()!=c.nodes.size()) throw ConfigError("Worker map must cover topology exactly");
    std::set<std::pair<std::string,std::uint16_t>> unique;
    for(const auto& w:workers) {
        fields(w,{"node_id","host","port"}); Endpoint e;
        e.node=number(w.at("node_id"),UINT32_MAX); e.host=w.at("host").get<std::string>(); e.port=number(w.at("port"),65535);
        (void)address(e.host,e.port);
        const auto n=std::find_if(c.nodes.begin(),c.nodes.end(),[&](const auto& v){return v.id==e.node;});
        if(n==c.nodes.end() || n->host!=e.host || !unique.emplace(e.host,e.port).second || !s.endpoints.emplace(e.node,e).second)
            throw ConfigError("Worker node/host/endpoint mismatch");
        if(std::any_of(c.nodes.begin(),c.nodes.end(),[&](const auto& v){return v.host==e.host && v.memcached_port==e.port;}))
            throw ConfigError("Worker endpoint overlaps cache endpoint");
    }
    return s;
}
int listen(const std::string& host,std::uint16_t port) {
    Socket s(::socket(AF_INET,SOCK_STREAM|SOCK_NONBLOCK|SOCK_CLOEXEC,0)); if(s.fd<0) throw std::runtime_error("WORKER_SOCKET");
    // Restart the same owned worker while old accepted connections are in
    // TIME_WAIT. SO_REUSEPORT is deliberately absent: two live owners still fail.
    int reuse=1; if(setsockopt(s.fd,SOL_SOCKET,SO_REUSEADDR,&reuse,sizeof(reuse))) throw std::runtime_error("WORKER_SOCKET");
    const auto addr=address(host,port);
    if(::bind(s.fd,reinterpret_cast<const sockaddr*>(&addr),sizeof(addr)) || ::listen(s.fd,16)) throw std::runtime_error("WORKER_BIND");
    const int result=s.fd; s.fd=-1; return result;
}
Json receive(int fd,Deadline deadline,WireMetrics& m,Bytes* payload) {
    m.received_frame={};
    std::uint32_t header[3]{}; transfer(fd,header,sizeof(header),false,deadline,m);
    if(ntohl(header[0])!=0x48524b32U) throw ConfigError("RPC requires hrkv-binary-v2; rebuild every worker and Coordinator");
    const auto size=ntohl(header[1]),raw=ntohl(header[2]);
    if(!size || size>frame_limit || raw>max_chunk_bytes || std::uint64_t(size)+raw>frame_limit)
        throw ConfigError("RPC frame size");
    if(raw && !payload) throw ConfigError("Unexpected RPC binary payload");
    m.received_frame.metadata_bytes=sizeof(header)+size; m.received_frame.payload_bytes=raw;
    std::string body(size,'\0'); transfer(fd,body.data(),body.size(),false,deadline,m);
    const bool compact=body.compare(0,23,"{\"compact_cooperative\":")==0;
    auto result=parse(body,compact);
    if(result.is_object() && result.contains("compact_cooperative")) {
        if(compact) {
            fields(result,{"compact_cooperative","message"});
            if(result.at("compact_cooperative")!=3) throw ConfigError("Cooperative compact version");
            auto decoded=std::move(result["message"]); result=std::move(decoded);
        } else result=expand_cooperative_json(result);
        m.compact_cooperative=true;
    }
    if(payload) { payload->resize(raw); if(raw) transfer(fd,payload->data(),raw,false,deadline,m); }
    if(result.is_object() && result.contains("status") && result.at("status").is_string()
        && result.at("status")=="MEMBERS_MISSING") throw MissingMembers(result.dump());
    return result;
}
void send(int fd,const Json& j,Deadline deadline,WireMetrics& m,const Bytes* payload) {
    m.sent_frame={};
    const auto modern=[](const Json& value) {
        return value.is_object() && value.value("cooperative_protocol",std::string())==cooperative_protocol;
    };
    m.compact_cooperative=m.compact_cooperative || modern(j) || (j.contains("job") && modern(j.at("job")));
    auto body=m.compact_cooperative?compact_cooperative_dump(j):j.dump(); const auto raw=payload?payload->size():0;
    if(body.empty() || body.size()>frame_limit || raw>max_chunk_bytes || body.size()+raw>frame_limit)
        throw ConfigError("RPC frame size");
    std::uint32_t header[]={htonl(0x48524b32U),htonl(static_cast<std::uint32_t>(body.size())),htonl(static_cast<std::uint32_t>(raw))};
    m.sent_frame.metadata_bytes=sizeof(header)+body.size(); m.sent_frame.payload_bytes=raw;
    iovec parts[]={{header,sizeof(header)},{body.data(),body.size()},
        {raw?const_cast<std::uint8_t*>(payload->data()):nullptr,raw}};
    send_parts(fd,parts,3,deadline,m);
}
int connect(const Endpoint& e,Deadline deadline) {
    Socket s(::socket(AF_INET,SOCK_STREAM|SOCK_NONBLOCK|SOCK_CLOEXEC,0)); if(s.fd<0) throw std::runtime_error("WORKER_SOCKET");
    const auto addr=address(e.host,e.port); const int result=::connect(s.fd,reinterpret_cast<const sockaddr*>(&addr),sizeof(addr));
    if(result && errno!=EINPROGRESS) throw std::runtime_error("WORKER_UNAVAILABLE");
    if(result) {
        ready(s.fd,POLLOUT,deadline); int error{}; socklen_t size=sizeof(error);
        if(getsockopt(s.fd,SOL_SOCKET,SO_ERROR,&error,&size) || error) throw std::runtime_error("WORKER_UNAVAILABLE");
    }
    int enabled=1;
    if(setsockopt(s.fd,IPPROTO_TCP,TCP_NODELAY,&enabled,sizeof(enabled))) throw std::runtime_error("WORKER_SOCKET");
    const auto fd=s.fd; s.fd=-1; return fd;
}
void validate_set_complete(const Json& event,const Json& target) {
    fields(event,{"rpc_version","op","completion_protocol","request_id","dataset_id","target_node_id",
        "target_sha256","stored_objects","clock_domain","write_completed_ns"});
    const auto& members=target.at("members");
    // Scoped pipeline intermediates hold a member commitment, not the full
    // target list. The target and entry/Coordinator validate the exact count.
    const bool committed=members.is_object() && members.value("format",std::string())=="sha256-v1";
    const auto count=committed?number(event.at("stored_objects")):
        members.is_array()?members.size():number(members.at("count"));
    if(event.at("rpc_version")!=1 || event.at("op")!="SET_COMPLETE" || event.at("completion_protocol")!=completion_protocol
        || event.at("request_id")!=target.at("request_id") || event.at("dataset_id")!=target.at("dataset_id")
        || event.at("target_node_id")!=target.at("node_id") || event.at("target_sha256")!=target.at("block_sha256")
        || !count || number(event.at("stored_objects"))!=count || !number(event.at("write_completed_ns"))
        || !event.at("clock_domain").is_string() || event.at("clock_domain")=="unavailable" || event.at("clock_domain")=="")
        throw ConfigError("SET completion binding");
}
Json receive_reply(int fd,Deadline deadline,WireMetrics& m,Bytes* payload,const Progress& progress) {
    for(;;) {
        auto reply=receive(fd,deadline,m,payload);
        if(reply.value("op",std::string())!="SET_COMPLETE") return reply;
        if((payload && !payload->empty()) || m.set_complete_received_ns) throw ConfigError("Duplicate/payload SET completion");
        m.set_complete_received_ns=now_ns(); m.set_complete=reply;
        if(progress) progress(reply);
    }
}
Json call(const Endpoint& e,const Json& j,Deadline deadline,WireMetrics& m,Bytes* response_payload,const Bytes* request_payload,
          const Progress& progress) {
    Socket s(connect(e,deadline));
    send(s.fd,j,deadline,m,request_payload);
    return receive_reply(s.fd,deadline,m,response_payload,[&](const Json& event) {
        const auto op=j.value("op",std::string());
        if(op!="WRITE_BLOCK" && op!="REPAIR_BLOCK" && op!="REPAIR_DIRECT" && op!="REPAIR_PIPELINE" && op!="REPAIR_COOPERATIVE" && op!="REPAIR_DUAL_PIPELINE")
            throw ConfigError("Unexpected SET completion");
        validate_set_complete(event,op=="WRITE_BLOCK"?j:j.at("target"));
        if(progress) progress(event);
    });
}
void prepare_memberships(const Json& full_job,const Settings& settings,Deadline deadline,MembershipPreparation& output) {
    const auto started=now_ns();
    output=MembershipPreparation{};
    std::mutex mutex;
    try {
        output.job=full_job;
        output.events=Json::array();
        std::map<std::string,Json> descriptors;
        auto collect=[&](const Json& descriptor) {
            if(descriptor.at("role")=="DATA") descriptors.emplace(membership_key(descriptor),descriptor);
        };
        collect(full_job.at("target"));
        if(full_job.contains("helpers")) for(const auto& helper:full_job.at("helpers")) collect(helper);
        if(full_job.contains("branches")) for(const auto& branch:full_job.at("branches"))
            for(const auto& helper:branch.at("helpers")) collect(helper);
        std::set<std::string> admitted;
        const auto repair_request_id=full_job.at("request_id");
        auto prepare=[&](const std::string& key,const Json& descriptor) {
            auto exchange=[&](const char* op,bool reference) {
                WireMetrics wire;
                Json event={{"phase",op},{"repair_request_id",repair_request_id},{"node_id",descriptor.at("node_id")},
                    {"membership_key",key},{"started_ns",now_ns()}};
                try {
                    const auto now=std::chrono::steady_clock::now();
                    const auto remaining=std::chrono::duration_cast<std::chrono::milliseconds>(deadline-now).count();
                    if(remaining<=0) throw std::runtime_error("WORKER_TIMEOUT");
                    const auto budget=std::min<std::uint64_t>(remaining,settings.rpc_timeout_ms);
                    if(!budget) throw ConfigError("Worker metadata budget invalid");
                    auto child=descriptor;
                    std::random_device random;
                    Id128 request{}; for(auto& byte:request) byte=random();
                    child["request_id"]=hex_encode(request);
                    child["budget_ms"]=budget;
                    if(reference) child["members"]=membership_reference(child.at("members"));
                    Json request_json={{"rpc_version",std::uint64_t(1)},{"op",op},{"descriptor",std::move(child)}};
                    event["request"]=request_json;
                    auto reply=call(settings.endpoints.at(number(descriptor.at("node_id"),UINT32_MAX)),request_json,
                        std::min(deadline,now+std::chrono::milliseconds(budget)),wire);
                    event["response"]=reply;
                    if(reply.at("status")!="OK" || reply.at("request_sha256")!=hex_encode(sha256(request_json.dump()))
                        || reply.at("membership_key")!=key) throw ConfigError("Worker metadata reply binding");
                    const char* result_field=reference?"present":"admitted";
                    if(!reply.at(result_field).is_boolean()) throw ConfigError("Worker metadata reply result");
                    const bool accepted=reply.at(result_field).get<bool>();
                    event["status"]="OK";
                    event["completed_ns"]=now_ns();
                    event["rpc_sent_bytes"]=wire.sent; event["rpc_received_bytes"]=wire.received;
                    event["request_frame"]=frame_json(wire.sent_frame); event["response_frame"]=frame_json(wire.received_frame);
                    std::lock_guard<std::mutex> lock(mutex);
                    output.sent+=wire.sent; output.received+=wire.received;
                    output.events.push_back(std::move(event));
                    if(reference && accepted) ++output.hits;
                    if(!reference && accepted) ++output.registered;
                    if(!reference && !accepted) ++output.capacity_rejected;
                    return accepted;
                } catch(const std::exception& error) {
                    if(dynamic_cast<const MissingMembers*>(&error)) event["response"]=parse(error.what());
                    event["status"]="ERROR"; event["error"]=error.what(); event["completed_ns"]=now_ns();
                    event["rpc_sent_bytes"]=wire.sent; event["rpc_received_bytes"]=wire.received;
                    event["request_frame"]=frame_json(wire.sent_frame); event["response_frame"]=frame_json(wire.received_frame);
                    std::lock_guard<std::mutex> lock(mutex);
                    output.sent+=wire.sent; output.received+=wire.received;
                    output.events.push_back(std::move(event));
                    throw;
                }
            };
            const bool present=exchange("MEMBERS_ENSURE",true);
            if(present || exchange("MEMBERS_REGISTER",false)) {
                std::lock_guard<std::mutex> lock(mutex);
                admitted.insert(key);
            }
        };
        auto next=descriptors.begin();
        while(next!=descriptors.end()) {
            std::vector<std::future<void>> pending;
            for(std::size_t count=0;count<16 && next!=descriptors.end();++count,++next) {
                const auto descriptor=next;
                pending.push_back(std::async(std::launch::async,[&,descriptor] { prepare(descriptor->first,descriptor->second); }));
            }
            std::exception_ptr failure;
            for(auto& task:pending) {
                try { task.get(); }
                catch(...) { if(!failure) failure=std::current_exception(); }
            }
            if(failure) std::rethrow_exception(failure);
        }
        auto replace=[&](Json& descriptor) {
            if(descriptor.at("role")=="DATA" && admitted.count(membership_key(descriptor)))
                descriptor["members"]=membership_reference(descriptor.at("members"));
        };
        replace(output.job.at("target"));
        if(output.job.contains("helpers")) for(auto& helper:output.job.at("helpers")) replace(helper);
        if(output.job.contains("branches")) for(auto& branch:output.job.at("branches"))
            for(auto& helper:branch.at("helpers")) replace(helper);
        output.elapsed_ns=now_ns()-started;
    } catch(...) {
        output.elapsed_ns=now_ns()-started;
        throw;
    }
}
}
