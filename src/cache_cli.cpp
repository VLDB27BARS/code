#include "hrkv/memcached_store.hpp"
#include "hrkv/hash.hpp"
#include "hrkv/hash_ring.hpp"
#include <nlohmann/json.hpp>
#include <iostream>
#include <set>

using namespace hrkv;
using Json=nlohmann::json;
namespace {
Json metrics_json(const CacheMetrics& m) {
    return {{"get_calls",m.get_calls},{"set_calls",m.set_calls},{"inspection_calls",m.inspection_calls},
        {"get_commands",m.get_commands},{"set_pipeline_batches",m.set_pipeline_batches},
        {"hits",m.hits},{"misses",m.misses},{"stored",m.stored},{"rejected",m.rejected},
        {"unavailable",m.unavailable},{"protocol_errors",m.protocol_errors},
        {"connections_opened",m.connections_opened},{"connections_closed",m.connections_closed},
        {"socket_sent_bytes",m.socket_sent_bytes},{"socket_received_bytes",m.socket_received_bytes},
        {"set_payload_sent_bytes",m.set_payload_sent_bytes},{"get_payload_received_bytes",m.get_payload_received_bytes}};
}
Bytes part(const Json& j,const std::string& name,std::uint32_t limit) {
    if (j.contains(name)==j.contains(name+"_hex")) throw ConfigError("Supply one identity representation");
    Bytes result;
    if (j.contains(name+"_hex")) result=hex_decode(j.at(name+"_hex").get<std::string>());
    else { auto s=j.at(name).get<std::string>(); result.assign(s.begin(),s.end()); }
    if (result.empty() || result.size()>limit) throw ConfigError("Identity length exceeds limits");
    return result;
}
std::uint64_t integer(const Json& j,const char* name,std::uint64_t maximum) {
    if (!j.at(name).is_number_unsigned() || j.at(name).get<std::uint64_t>()>maximum) throw ConfigError("Invalid integer");
    return j.at(name).get<std::uint64_t>();
}
Json execute(MemcachedStore& cache,const Config& c,const ConsistentHashRing& ring,const Json& j) {
    if (!j.is_object() || !j.contains("op") || !j.at("op").is_string()) throw ConfigError("Missing op");
    auto op=j.at("op").get<std::string>();
    std::set<std::string> allowed{"op","deadline_ms"};
    if (op=="check" || op=="disconnect") allowed.insert("node_id");
    else if (op=="set" || op=="get") {
        allowed.insert({"node_id","internal_key","table","table_hex","key","key_hex"});
        if (op=="set") allowed.insert("value_hex");
    } else if (op!="metrics") throw ConfigError("Unknown op");
    for (auto it=j.begin();it!=j.end();++it) if (!allowed.count(it.key())) throw ConfigError("Unknown field");
    auto remaining=j.contains("deadline_ms") ? integer(j,"deadline_ms",c.proxy.request_timeout_ms) : c.proxy.request_timeout_ms;
    auto deadline=std::chrono::steady_clock::now()+std::chrono::milliseconds(remaining);
    if (op=="metrics") {
        Json per_node=Json::object();
        for (const auto& node:c.nodes) per_node[std::to_string(node.id)]=metrics_json(cache.node_metrics(node.id));
        return {{"status","OK"},{"metrics",metrics_json(cache.metrics())},{"nodes",per_node}};
    }
    if (op=="disconnect") {
        auto id=static_cast<NodeId>(integer(j,"node_id",UINT32_MAX));
        bool found=false; for (const auto& node:c.nodes) if (node.id==id) found=true;
        if (!found) throw ConfigError("Unknown node");
        cache.disconnect(id); return {{"status","OK"}};
    }
    if (op=="check") {
        Json rows=Json::array();
        std::string status="OK";
        bool found=false;
        for (const auto& node:c.nodes) {
            if (j.contains("node_id") && node.id!=integer(j,"node_id",UINT32_MAX)) continue;
            found=true;
            auto report=cache.inspect(node.id,deadline);
            auto node_status=report.status==Status::Ok ? "OK" : report.status==Status::BackendUnavailable ? "BACKEND_UNAVAILABLE" : "INTEGRITY_ERROR";
            if (report.status!=Status::Ok) status=node_status;
            rows.push_back({{"node_id",node.id},{"host",node.host},{"port",node.memcached_port},{"status",node_status},
                {"error_code",report.error_code},{"version",report.version},{"settings",report.settings},
                {"stats",report.stats},{"mismatches",report.mismatches}});
        }
        if (!found) throw ConfigError("Unknown node");
        return {{"status",status},{"nodes",rows},{"metrics",metrics_json(cache.metrics())}};
    }
    std::string internal;
    NodeId node{},home{};
    bool identity=!j.contains("internal_key");
    if (!identity) {
        for (const char* field:{"table","table_hex","key","key_hex"}) if (j.contains(field)) throw ConfigError("Mixed raw and object key");
        internal=j.at("internal_key").get<std::string>();
        node=static_cast<NodeId>(integer(j,"node_id",UINT32_MAX));
    } else {
        auto table=part(j,"table",c.objects.max_table_bytes),key=part(j,"key",c.objects.max_key_bytes);
        auto digest=object_key_digest(table,key);
        internal=object_item_key(c.dataset_id,digest,1);
        home=ring.owner(digest);
        node=j.contains("node_id") ? static_cast<NodeId>(integer(j,"node_id",UINT32_MAX)) : home;
    }
    Json result{{"node_id",node},{"internal_key",internal}};
    if (identity) result["home_node_id"]=home;
    if (op=="set") {
        auto value=hex_decode(j.at("value_hex").get<std::string>());
        if (value.empty() || value.size()>c.objects.max_value_bytes) throw ConfigError("Object value length exceeds limits");
        auto stored=cache.set(node,internal,value,deadline);
        result["status"]=cache_result_name(stored);
        result["cache_written"]=stored==CacheResult::Stored;
        result["durable"]=false;
    } else {
        auto read=cache.get(node,internal,deadline);
        result["status"]=cache_result_name(read.result);
        result["received_payload_bytes"]=read.returned_value_bytes;
        result["value_hex"]=read.result==CacheResult::Hit ? Json(hex_encode(read.value)) : Json(nullptr);
    }
    result["metrics"]=metrics_json(cache.metrics());
    return result;
}
Json parse(const std::string& input) {
    std::vector<std::set<std::string>> keys;
    auto callback=[&](int depth,Json::parse_event_t event,Json& parsed) {
        if (depth>16) throw ConfigError("JSON depth");
        if (event==Json::parse_event_t::object_start) keys.emplace_back();
        if (event==Json::parse_event_t::key && !keys.back().insert(parsed.get<std::string>()).second) throw ConfigError("Duplicate field");
        if (event==Json::parse_event_t::object_end) keys.pop_back();
        return true;
    };
    return Json::parse(input,callback);
}
} // namespace

int main(int argc,char** argv) {
    try {
        if (argc<2) throw ConfigError("Command required");
        std::string command=argv[1];
        std::filesystem::path root=std::filesystem::current_path(),path="configs/local.json";
        Json request{{"op",command}};
        std::set<std::string> seen;
        for (int i=2;i<argc;i+=2) {
            std::string option=argv[i];
            if (i+1>=argc || !seen.insert(option).second) throw ConfigError("Missing or duplicate argument");
            std::string value=argv[i+1];
            if (option=="--config") path=value;
            else if (option=="--project-root") root=value;
            else {
                static const std::map<std::string,std::string> options{{"--node-id","node_id"},{"--internal-key","internal_key"},
                    {"--table","table"},{"--table-hex","table_hex"},{"--key","key"},{"--key-hex","key_hex"},
                    {"--value-hex","value_hex"},{"--deadline-ms","deadline_ms"}};
                auto found=options.find(option);
                if (found==options.end()) throw ConfigError("Unknown argument");
                if (option=="--node-id" || option=="--deadline-ms") {
                    if (value.empty() || value.find_first_not_of("0123456789")!=std::string::npos) throw ConfigError("Invalid number");
                    request[found->second]=std::stoull(value);
                } else request[found->second]=value;
            }
        }
        if (command=="session" && request.size()!=1) throw ConfigError("Session does not accept object fields");
        auto c=load_config(path,root);
        ConsistentHashRing ring(c.ring,c.nodes);
        MemcachedStore cache(c);
        if (command=="session") {
            std::cout<<Json{{"status","OK"},{"kind","CACHE_SESSION"},{"dataset_id",hex_encode(c.dataset_id)},
                {"topology_sha256",hex_encode(ring.topology_digest())}}.dump()<<std::endl;
            for (;;) {
                std::string line;
                bool got=false,oversized=false;
                char ch;
                while (std::cin.get(ch)) {
                    got=true; if (ch=='\n') break;
                    if (line.size()<c.proxy.max_line_bytes) line+=ch; else oversized=true;
                }
                if (!got) break;
                Json result;
                try {
                    if (oversized) throw ConfigError("Oversized request");
                    result=execute(cache,c,ring,parse(line));
                } catch (const std::exception&) { result={{"status","INVALID_ARGUMENT"}}; }
                std::cout<<result.dump()<<std::endl;
            }
            return 0;
        }
        auto result=execute(cache,c,ring,request);
        std::cout<<result.dump()<<'\n';
        auto status=result.at("status");
        return status=="OK" || status=="HIT" || status=="STORED" ? 0 : 2;
    } catch (const std::exception&) {
        std::cerr<<Json{{"status","INVALID_ARGUMENT"},{"error","Invalid command, request, or configuration"}}.dump()<<'\n';
        return 2;
    }
}
