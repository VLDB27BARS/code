#include "worker_rpc.hpp"
#include "worker_membership.hpp"
#include "hrkv/base64.hpp"
#include "hrkv/encoding.hpp"
#include "hrkv/memcached_store.hpp"
#include "hrkv/hierarchical_codec.hpp"
#include <algorithm>
#include <array>
#include <csignal>
#include <condition_variable>
#include <deque>
#include <fstream>
#include <future>
#include <functional>
#include <iostream>
#include <mutex>
#include <memory>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <openssl/evp.h>
#include <poll.h>
#include <set>
#include <sys/socket.h>
#include <thread>

using namespace hrkv;
namespace rpc=hrkv::worker_rpc;
using Json=rpc::Json;
namespace {
volatile std::sig_atomic_t stopping=0;
void stop(int) { stopping=1; }
// Incremental stream verification avoids retaining a second complete block
// merely to hash it after the last packet.
class WorkerHash {
    std::unique_ptr<EVP_MD_CTX,decltype(&EVP_MD_CTX_free)> context_{EVP_MD_CTX_new(),EVP_MD_CTX_free};
public:
    WorkerHash() {
        if(!context_ || EVP_DigestInit_ex(context_.get(),EVP_sha256(),nullptr)!=1) throw std::runtime_error("SHA256_INIT");
    }
    void update(const Bytes& value) {
        update(value.data(),value.size());
    }
    void update(const std::uint8_t* data,std::size_t size) {
        if(EVP_DigestUpdate(context_.get(),data,size)!=1) throw std::runtime_error("SHA256_UPDATE");
    }
    Digest finish() {
        Digest result{}; unsigned size=0;
        if(EVP_DigestFinal_ex(context_.get(),result.data(),&size)!=1 || size!=result.size()) throw std::runtime_error("SHA256_FINAL");
        return result;
    }
};
#include "worker_storage.hpp"
Json metrics(const CacheMetrics& a,const CacheMetrics& b) {
    return {{"get_calls",b.get_calls-a.get_calls},{"set_calls",b.set_calls-a.set_calls},
        {"get_commands",b.get_commands-a.get_commands},{"set_pipeline_batches",b.set_pipeline_batches-a.set_pipeline_batches},
        {"get_payload_bytes",b.get_payload_received_bytes-a.get_payload_received_bytes},
        {"set_payload_bytes",b.set_payload_sent_bytes-a.set_payload_sent_bytes},
        {"socket_sent_bytes",b.socket_sent_bytes-a.socket_sent_bytes},{"socket_received_bytes",b.socket_received_bytes-a.socket_received_bytes}};
}
#include "worker_compute.hpp"
#include "worker_pipeline.hpp"
#include "worker_cooperative.hpp"
#include "worker_dual_pipeline.hpp"
}
int main(int argc,char** argv) {
    try {
        if(argc<2 || std::string(argv[1])!="serve") throw ConfigError("Usage: hrkv-worker serve --config PATH --workers PATH --node-id ID [--log PATH] [--listen-host IPv4]");
        std::map<std::string,std::string> args;
        for(int i=2;i<argc;i+=2) if(i+1>=argc || !args.emplace(argv[i],argv[i+1]).second) throw ConfigError("Worker arguments");
        for(const auto& a:args)
            if(a.first!="--config" && a.first!="--workers"
                && a.first!="--node-id" && a.first!="--log"
                && a.first!="--project-root" && a.first!="--listen-host")
                throw ConfigError("Worker unknown argument");
        auto c=load_config(args.at("--config"),args.count("--project-root")?std::filesystem::path(args.at("--project-root")):std::filesystem::current_path());
        if(!c.coding.enabled || !c.grouping.enabled) throw ConfigError("Worker requires coded fixed-length dataset");
        (void)JerasureCodec{}.profile(c.coding.parameters);
        const auto settings=rpc::load_settings(args.at("--workers"),c);
        const auto value=std::stoull(args.at("--node-id")); if(value>UINT32_MAX || std::to_string(value)!=args.at("--node-id")) throw ConfigError("Worker node ID");
        const auto node=static_cast<NodeId>(value); const auto endpoint=settings.endpoints.at(node);
        membership_owner=node;
        const std::string listen_host = args.count("--listen-host")
            ? args.at("--listen-host")
            : endpoint.host;
        rpc::Socket server(rpc::listen(listen_host, endpoint.port));
        MemcachedStore cache(c);
        std::ofstream log;
        if(args.count("--log")) { log.open(args.at("--log"),std::ios::app); log.exceptions(std::ios::badbit|std::ios::failbit); }
        std::signal(SIGTERM,stop); std::signal(SIGINT,stop);
        std::cerr<<Json{{"event","WORKER_READY"},{"node_id",node},{"dataset_id",hex_encode(c.dataset_id)},
            {"host",endpoint.host},{"listen_host",listen_host},{"port",endpoint.port},{"rpc_version",1},{"wire_format",rpc::wire_format},
            {"pipeline_protocol",rpc::pipeline_protocol},
            {"cooperative_protocol",rpc::cooperative_protocol},
            {"completion_protocol",rpc::completion_protocol},
            {"dual_pipeline_protocol",rpc::dual_pipeline_protocol},
            {"operations",{"READ_INTERVAL","WRITE_BLOCK","REPAIR_BLOCK","REPAIR_DIRECT","ACCUMULATE_INTERVAL","REPAIR_PIPELINE","PIPELINE_STAGE","PIPELINE_PREPARE","REPAIR_COOPERATIVE","COOP_AGGREGATE","COOP_SOURCE","REPAIR_DUAL_PIPELINE","REPAIR_PIPELINE_INTERVAL","MEMBERS_ENSURE","MEMBERS_REGISTER"}}}.dump()<<std::endl;
        while(!stopping) {
            pollfd p{server.fd,POLLIN,0}; if(::poll(&p,1,250)<=0) continue;
            rpc::Socket client(::accept4(server.fd,nullptr,nullptr,SOCK_NONBLOCK|SOCK_CLOEXEC)); if(client.fd<0) continue;
            int enabled=1; (void)setsockopt(client.fd,IPPROTO_TCP,TCP_NODELAY,&enabled,sizeof(enabled));
            const auto start=std::chrono::steady_clock::now();
            auto deadline=start+std::chrono::milliseconds(settings.rpc_timeout_ms);
            const auto before=cache.metrics(); rpc::WireMetrics wire; Bytes request_payload,response_payload;
            Json request,response,report={{"node_id",node},{"wire_format",rpc::wire_format}};
            std::function<void()> after_response;
            const rpc::Progress progress=[&](const Json& event) { rpc::send(client.fd,event,deadline,wire); };
            try {
                request=rpc::receive(client.fd,deadline,wire,&request_payload);
                report["request_frame"]=rpc::frame_json(wire.received_frame);
                report["clock_domain"]=rpc::clock_domain();
                const auto operation=request.value("op",std::string());
                if(!request_payload.empty() && operation!="WRITE_BLOCK" && operation!="ACCUMULATE_INTERVAL")
                    throw ConfigError("Unexpected request binary payload");
                if(operation=="MEMBERS_ENSURE" || operation=="MEMBERS_REGISTER") {
                    rpc::fields(request,{"rpc_version","op","descriptor"});
                    if(rpc::number(request.at("rpc_version"))!=1) throw ConfigError("Membership RPC version");
                    const auto& descriptor=request.at("descriptor");
                    const auto& members=descriptor.at("members");
                    const bool reference=members.is_object() && members.value("format",std::string())=="sha256-v1";
                    if((operation=="MEMBERS_ENSURE")!=reference || descriptor.at("role")!="DATA")
                        throw ConfigError("Membership RPC representation");
                    (void)validate_storage(descriptor,c,node,false,operation=="MEMBERS_ENSURE",true);
                    const auto key=rpc::membership_key(descriptor);
                    const bool present=static_cast<bool>(memberships.get(key));
                    report["op"]=operation; report["request_id"]=descriptor.at("request_id");
                    report["membership_key"]=key; report["membership_present"]=present;
                    response={{"status","OK"},{"membership_key",key}};
                    response[operation=="MEMBERS_ENSURE"?"present":"admitted"]=present;
                }
                else if(operation=="REPAIR_BLOCK" || operation=="REPAIR_DIRECT" || operation=="REPAIR_PIPELINE" || operation=="PIPELINE_STAGE"
                    || operation=="PIPELINE_PREPARE" || operation=="REPAIR_COOPERATIVE" || operation=="COOP_AGGREGATE" || operation=="COOP_SOURCE"
                    || operation=="REPAIR_DUAL_PIPELINE" || operation=="REPAIR_PIPELINE_INTERVAL") {
                    const auto budget=rpc::number(request.at("budget_ms"),max_repair_budget_ms);
                    if(!budget) throw ConfigError("Repair budget");
                    deadline=std::min(start+std::chrono::milliseconds(settings.repair_timeout_ms),
                        start+std::chrono::milliseconds(budget));
                    if(operation=="REPAIR_BLOCK" || operation=="REPAIR_DIRECT") response=execute_repair(request,c,node,cache,settings,deadline,report,progress);
                    else if(operation=="REPAIR_PIPELINE" || operation=="PIPELINE_STAGE" || operation=="PIPELINE_PREPARE" || operation=="REPAIR_PIPELINE_INTERVAL")
                        response=execute_pipeline(request,c,node,cache,settings,deadline,report,client.fd,wire,server.fd);
                    else if(operation=="REPAIR_DUAL_PIPELINE")
                        response=execute_dual_pipeline(request,c,node,cache,settings,deadline,report,client.fd,server.fd,progress,after_response);
                    else response=execute_cooperative(request,c,node,cache,settings,deadline,report,client.fd,wire,after_response,progress);
                }
                else if(request.value("op",std::string())=="ACCUMULATE_INTERVAL")
                    response=execute_accumulate(request,c,node,cache,deadline,report,request_payload,response_payload);
                else if(operation=="WRITE_BLOCK") response=execute_storage(request,c,node,cache,deadline,report,nullptr,&request_payload,progress);
                else response=execute_storage(request,c,node,cache,deadline,report,&response_payload);
            } catch(const rpc::MissingMembers& e) { report["error"]=e.what();response={{"status","MEMBERS_MISSING"},{"error",e.what()}}; }
              catch(const ConfigError& e) { report["error"]=e.what();response={{"status","INVALID_ARGUMENT"}}; }
              catch(const nlohmann::json::exception& e) { report["error"]=e.what();response={{"status","INVALID_ARGUMENT"}}; }
              catch(const std::invalid_argument&) { response={{"status","INVALID_ARGUMENT"}}; }
              catch(const std::exception& e) { response={{"status","BACKEND_UNAVAILABLE"},{"error",e.what()}}; }
            const auto cache_metrics=metrics(before,cache.metrics());
            // A v3 stream's single END already contains its verified receipt.
            // Keep the generic outer counters in the journal, not a second ACK.
            if(response.value("op",std::string())!="COOP_END") {
                response["cache_metrics"]=cache_metrics;
                response["item_count"]=report.value("item_count",std::uint64_t(0));
                response["item_counts"]=report.value("item_counts",Json::object());
                response["items_truncated"]=report.value("items_truncated",false);
            }
            if(request.is_object() && !response.contains("request_sha256")) response["request_sha256"]=hex_encode(sha256(request.dump()));
            if(response.contains("request_sha256")) report["request_sha256"]=response.at("request_sha256");
            report["status"]=response.at("status"); report["cache_metrics"]=cache_metrics;
            if(request.is_object() && request.contains("op") && (request.at("op")=="REPAIR_BLOCK" || request.at("op")=="REPAIR_DIRECT")) report["receipt"]=rpc::without_payload(response);
            if(response.value("status",std::string())!="OK") response_payload.clear();
            try { rpc::send(client.fd,response,deadline,wire,&response_payload); } catch(const std::exception&) { report["response_sent"]=false; }
            report["response_frame"]=rpc::frame_json(wire.sent_frame);
            report["rpc_sent_bytes"]=wire.sent; report["rpc_received_bytes"]=wire.received;
            report["elapsed_us"]=std::chrono::duration_cast<std::chrono::microseconds>(std::chrono::steady_clock::now()-start).count();
            if(after_response) {
                try { after_response(); }
                catch(const std::exception& error) { report["diagnostic_error"]=error.what(); }
            }
            if(log.is_open()) { log<<report.dump()<<'\n'; log.flush(); }
        }
        return 0;
    } catch(const std::exception& e) { std::cerr<<Json{{"status","ERROR"},{"error",e.what()}}.dump()<<'\n'; return 2; }
}
