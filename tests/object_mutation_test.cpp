#include "hrkv/object_service.hpp"
#include "hrkv/hash.hpp"
#include <chrono>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <map>
#include <memory>
#include <stdexcept>

// The production service and journal run unchanged; only network cache I/O is
// replaced. Build this test without MySQL to exercise an unavailable backup.
namespace hrkv {
struct MemcachedStore::Impl {};
MemcachedStore::MemcachedStore(const Config&):impl_(std::make_unique<Impl>()){}
MemcachedStore::~MemcachedStore()=default;
CacheRead MemcachedStore::get(NodeId,const std::string&,Deadline){throw std::runtime_error("Unexpected native cache");}
CacheResult MemcachedStore::set(NodeId,const std::string&,const Bytes&,Deadline){throw std::runtime_error("Unexpected native cache");}
CacheMetrics MemcachedStore::metrics()const{return {};}
const char* cache_result_name(CacheResult result){return result==CacheResult::Hit?"HIT":"MISS";}
}
namespace {
using namespace hrkv;
struct State {std::map<std::pair<NodeId,std::string>,Bytes> values;bool fail_set{};std::uint64_t gets{};};
class Cache final:public CacheStore {
    std::shared_ptr<State> state;
public:
    explicit Cache(std::shared_ptr<State> s):state(std::move(s)){}
    CacheRead get(NodeId node,const std::string& key,Deadline)override{++state->gets;auto v=state->values.find({node,key});return v==state->values.end()?CacheRead{CacheResult::Miss,{}}:CacheRead{CacheResult::Hit,v->second};}
    CacheResult set(NodeId node,const std::string& key,const Bytes& value,Deadline)override{if(state->fail_set){state->fail_set=false;return CacheResult::Unavailable;}state->values[{node,key}]=value;return CacheResult::Stored;}
};
void check(bool v,const char* message){if(!v)throw std::runtime_error(message);}
Deadline limit(){return std::chrono::steady_clock::now()+std::chrono::seconds(2);}
}
int main(){
    using namespace hrkv;
    const auto path=std::filesystem::temp_directory_path()/("hrkv-service-test-"+std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()));
    try{
        Config c;c.project_root=path;c.dataset_id=parse_id128("48524b56000040008000000000000001");c.ring={"sha256-u64be-v1",1,42,8};
        c.nodes={{0,NodeRole::Active,"127.0.0.1",12111},{1,NodeRole::Active,"127.0.0.1",12112}};
        c.objects.max_table_bytes=128;c.objects.max_key_bytes=128;c.objects.max_value_bytes=4;c.objects.max_objects=100;
        c.grouping.enabled=true;c.grouping.value_bytes=4;c.coding.parameters.chunk_bytes=8;c.read.mysql_fallback_enabled=true;
        c.mysql.host="127.0.0.1";c.mysql.port=1;c.mysql.username_env="HRKV_TEST_MISSING_USER";c.mysql.password_env="HRKV_TEST_MISSING_PASSWORD";
        auto cache=std::make_shared<State>();ObjectIdentity identity{c.dataset_id,{'t'},{'k'}};std::uint64_t request=0;
        auto id=[&](){Id128 r{};r[0]=static_cast<std::uint8_t>(++request);return r;};
        auto write=[&](char v){return InsertRequest{id(),identity,Bytes(4,v)};};
        auto read=[&](){return ReadRequest{id(),identity};};
        std::uint64_t queued{};
        {
            FoundationObjectService service(c,std::make_unique<Cache>(cache));
            auto first=write('a');auto a=service.insert(first,limit());check(a.status==Status::Ok&&!a.durable&&a.cache_written,"SQL outage blocked insert or claimed synchronous durability");
            auto retry=service.insert(first,limit());check(retry.status==Status::Ok&&retry.replayed,"insert retry was not idempotent");
            check(service.insert(write('x'),limit()).status==Status::AlreadyExists,"duplicate INSERT replaced current version");
            check(service.read(read(),limit()).value==Bytes(4,'a'),"cache read incorrect");check(service.metrics().mysql_lookup_calls==0,"normal READ consulted SQL");
            auto update=write('b');auto b=service.update(update,limit());check(b.status==Status::Ok&&b.object_version==2,"UPDATE failed without SQL");
            check(service.update(update,limit()).replayed,"update replay created another version");
            check(cache->values.size()==2,"UPDATE overwrote a retained version");
            const auto count=service.directory_size();cache->fail_set=true;check(service.update(write('c'),limit()).status==Status::BackendUnavailable,"failed SET acknowledged");check(service.directory_size()==count,"failed SET created metadata");check(service.read(read(),limit()).value==Bytes(4,'b'),"failed SET changed visibility");
            auto del=read();check(service.erase(del,limit()).status==Status::Ok,"DELETE required SQL");check(service.erase(del,limit()).replayed,"delete retry lost idempotency");
            auto gets=cache->gets;check(service.read(read(),limit()).status==Status::NotFound&&cache->gets==gets,"deleted key touched old data");
            check(service.metrics().mysql_lookup_calls==0,"DELETE or ordinary read queried SQL");
            queued=service.pending_persistence();check(queued>=5,"successful mutations were not queued");
            auto snapshot=load_local_metadata(c);check(snapshot.directory.objects.size()==2&&snapshot.heads.heads.front().deleted,"local repair snapshot incomplete");
        }
        {
            // Model an interrupted append; readers and the next writer must
            // preserve all complete metadata records and discard the suffix.
            std::ofstream tail(local_metadata_path(c),std::ios::app);tail<<"{\"partial\":";
        }
        {
            FoundationObjectService service(c,std::make_unique<Cache>(cache));check(service.pending_persistence()==queued,"restart discarded pending backups");check(service.read(read(),limit()).status==Status::NotFound,"restart resurrected deleted key");
            auto inserted=service.insert(write('d'),limit());check(inserted.status==Status::Ok&&*inserted.object_version==3,"reinsert overwrote retained version");check(service.read(read(),limit()).value==Bytes(4,'d'),"reinsert visibility incorrect");
            check(load_local_metadata(c).directory.objects.size()==3,"recovered journal failed after interrupted append");
            // Simulating a repair writeback of an old version must not undo deletion/current head.
            const auto snapshot=load_local_metadata(c);for(const auto& old:snapshot.directory.objects)if(old.key_digest!=snapshot.heads.heads.front().physical_digest)cache->values[{old.location.actual_node,object_item_key(c.dataset_id,old.key_digest,1)}]=Bytes(4,'a');
            check(service.read(read(),limit()).value==Bytes(4,'d'),"repairing an old value changed logical visibility");
            check(service.metrics().mysql_lookup_calls==0,"restart/read queried SQL");
        }
        std::filesystem::remove_all(path);std::cout<<"offline mutations, durable async queue, local metadata recovery and version visibility: PASS\n";return 0;
    }catch(const std::exception& e){std::cerr<<e.what()<<'\n';std::filesystem::remove_all(path);return 1;}
}
