#include "hrkv/object_service.hpp"
#include "hrkv/base64.hpp"
#include "hrkv/hash.hpp"
#include "grouping_json.hpp"
#include "encoding_json.hpp"
#include "degraded_read_json.hpp"
#include <nlohmann/json.hpp>
#include <iostream>
#include <map>
#include <set>
using namespace hrkv;
using Json=nlohmann::json;
namespace {
Json execute(FoundationObjectService& service,const Config& c,const Json& j,Deadline deadline){
    Json response={{"status","INVALID_ARGUMENT"},{"object_version",nullptr},{"node_id",nullptr},{"durable",false},{"cache_written",false},{"encoded",false},{"replayed",false},{"source","NONE"},{"value_b64",nullptr},{"cache_refilled",false}};
    try{
        if(!j.is_object()||j.at("format_version")!=1||parse_id128(j.at("dataset_id").get<std::string>())!=c.dataset_id)return response;
        auto operation=j.at("op").get<std::string>();
        std::set<std::string> fields{"format_version","dataset_id","op","request_id","table_b64","key_b64"};
        if(operation=="INSERT"||operation=="UPDATE")fields.insert("value_b64");
        for(auto it=j.begin();it!=j.end();++it)if(!fields.count(it.key()))return response;
        auto id=parse_id128(j.at("request_id").get<std::string>());response["request_id"]=hex_encode(id);response["op"]=operation;
        ObjectIdentity identity{c.dataset_id,base64_decode(j.at("table_b64").get<std::string>()),base64_decode(j.at("key_b64").get<std::string>())};
        if(operation=="INSERT"||operation=="UPDATE"||operation=="DELETE"){
            InsertResponse result;
            if(operation=="DELETE")result=service.erase({id,identity},deadline);
            else{auto value=base64_decode(j.at("value_b64").get<std::string>());result=operation=="INSERT"?service.insert({id,identity,std::move(value)},deadline):service.update({id,identity,std::move(value)},deadline);}
            response["status"]=status_name(result.status);response["object_version"]=result.object_version?Json(*result.object_version):Json(nullptr);response["node_id"]=result.node_id?Json(*result.node_id):Json(nullptr);
            response["cache_written"]=result.cache_written;response["encoded"]=result.encoded;response["replayed"]=result.replayed;response["membership"]=membership_json(result.membership);
        }else if(operation=="READ"){
            auto result=service.read({id,identity},deadline);response["status"]=status_name(result.status);
            if(result.degraded_read)response["degraded_read"]=degraded_read_json(*result.degraded_read);
            if(result.status==Status::Ok){response["object_version"]=*result.object_version;response["node_id"]=*result.node_id;response["value_b64"]=base64_encode(result.value);response["encoded"]=service.encoded(identity);response["source"]=result.source==ReadSource::Cache?"CACHE":result.source==ReadSource::Degraded?"DEGRADED":"MYSQL";response["cache_refilled"]=result.cache_refilled;}
        }
    }catch(const std::exception&){}
    return response;
}
Bytes argument_bytes(const std::map<std::string,std::string>& a,const std::string& field){auto text=a.find("--"+field),hex=a.find("--"+field+"-hex");if((text!=a.end())==(hex!=a.end()))throw ConfigError("Specify one identity representation");return hex!=a.end()?hex_decode(hex->second):Bytes(text->second.begin(),text->second.end());}
Json parse_request(const std::string& line){std::vector<std::set<std::string>> keys;return Json::parse(line,[&](int depth,Json::parse_event_t event,Json& value){if(depth>16)throw ConfigError("Request nesting limit exceeded");if(event==Json::parse_event_t::object_start)keys.emplace_back();if(event==Json::parse_event_t::key&&!keys.back().insert(value.get<std::string>()).second)throw ConfigError("Duplicate request field");if(event==Json::parse_event_t::object_end)keys.pop_back();return true;});}
}
int main(int argc,char**argv){
    try{
        if(argc<2)throw ConfigError("Command required: serve, insert, update, delete, read, encode, drain, check");
        std::string command=argv[1];std::map<std::string,std::string> args;bool drain=false;
        for(int i=2;i<argc;++i){std::string option=argv[i];if(option=="--drain-after-eof"){drain=true;continue;}if(i+1>=argc||args.count(option))throw ConfigError("Missing or duplicate option");args.emplace(option,argv[++i]);}
        auto root=args.count("--project-root")?std::filesystem::path(args.at("--project-root")):std::filesystem::current_path();auto path=args.count("--config")?std::filesystem::path(args.at("--config")):std::filesystem::path("configs/local.json");
        std::set<std::string> allowed{"--project-root","--config"};
        if(command=="insert"||command=="update"||command=="delete"||command=="read")allowed.insert({"--request-id","--table","--table-hex","--key","--key-hex"});
        if(command=="insert"||command=="update")allowed.insert({"--value-hex","--value-b64"});
        for(const auto& arg:args)if(!allowed.count(arg.first))throw ConfigError("Unknown command option");
        if(drain&&command!="serve")throw ConfigError("--drain-after-eof is only valid for serve");
        auto config=load_config(path,root);FoundationObjectService service(config);
        auto limit=[&](){return std::chrono::steady_clock::now()+std::chrono::milliseconds(config.proxy.request_timeout_ms);};
        auto protect=[&](){return service.drain(std::chrono::steady_clock::now()+std::chrono::milliseconds(config.encoding.drain_budget_ms));};
        auto perform=[&](const Json& request){const auto start=std::chrono::steady_clock::now();auto r=execute(service,config,request,limit());r["elapsed_us"]=std::chrono::duration_cast<std::chrono::microseconds>(std::chrono::steady_clock::now()-start).count();std::cout<<r.dump()<<std::endl;return r.at("status")=="OK";};
        if(command=="serve"){
            std::cerr<<Json{{"event","PROXY_READY"},{"status","OK"},{"dataset_id",hex_encode(config.dataset_id)},{"directory_objects",service.directory_size()}}.dump()<<std::endl;
            for(;;){std::string line;bool oversized=false,got=false;char ch;while(std::cin.get(ch)){got=true;if(ch=='\n')break;if(line.size()<config.proxy.max_line_bytes)line+=ch;else oversized=true;}if(!got)break;try{if(oversized)throw ConfigError("Request too large");perform(parse_request(line));}catch(const std::exception&){std::cout<<Json{{"status","INVALID_ARGUMENT"}}.dump()<<std::endl;}if(config.coding.enabled)service.encode_pending(limit());}
            if(drain){auto r=protect();if(r.status!=Status::Ok)return 2;}
            std::cerr<<Json{{"event","PROXY_STOPPED"},{"pending_persistence",service.pending_persistence()}}.dump()<<std::endl;return 0;
        }
        if(command=="encode"||command=="drain"){auto r=protect();auto j=encoding_result_json(r);j["encoding"]=encoding_json(config,service.encoding());std::cout<<j.dump()<<std::endl;return r.status==Status::Ok&&!r.budget_exhausted?0:2;}
        if(command=="check"){std::cout<<Json{{"status","OK"},{"dataset_id",hex_encode(config.dataset_id)},{"directory_objects",service.directory_size()},{"pending_persistence",service.pending_persistence()},{"metadata",local_metadata_path(config).string()}}.dump()<<std::endl;return 0;}
        if(command!="insert"&&command!="update"&&command!="delete"&&command!="read")throw ConfigError("Unknown command");
        const auto op=command=="insert"?"INSERT":command=="update"?"UPDATE":command=="delete"?"DELETE":"READ";
        Json request={{"format_version",1},{"op",op},{"dataset_id",hex_encode(config.dataset_id)},{"request_id",args.at("--request-id")},{"table_b64",base64_encode(argument_bytes(args,"table"))},{"key_b64",base64_encode(argument_bytes(args,"key"))}};
        if(command=="insert"||command=="update"){if(args.count("--value-hex")==args.count("--value-b64"))throw ConfigError("Specify one value representation");request["value_b64"]=args.count("--value-b64")?args.at("--value-b64"):base64_encode(hex_decode(args.at("--value-hex")));}
        const bool success=perform(request);if(success&&config.coding.enabled&&(command=="insert"||command=="update"))service.encode_pending(limit());return success?0:2;
    }catch(const std::exception& e){std::cerr<<Json{{"status","ERROR"},{"error",e.what()}}.dump()<<std::endl;return 2;}
}
