#include "hrkv/object_service.hpp"
#include "hrkv/hash.hpp"
#include "hrkv/base64.hpp"
#include "hrkv/hierarchical_codec.hpp"
#include "../src/backup_backend.hpp"
#include <atomic>
#include <filesystem>
#include <iostream>
#include <map>
#include <mutex>
#include <thread>

namespace fixture {
using namespace hrkv;
std::map<std::pair<NodeId,std::string>,Bytes> cache;
std::map<Digest,Bytes> backups;
std::mutex backup_mutex;
std::atomic<unsigned> sql_reads{},sql_writes{};
void check(bool v,const char* m){if(!v)throw std::runtime_error(m);}
}
namespace hrkv {
struct MemcachedStore::Impl {};
MemcachedStore::MemcachedStore(const Config&):impl_(std::make_unique<Impl>()){}
MemcachedStore::~MemcachedStore()=default;
CacheRead MemcachedStore::get(NodeId n,const std::string& key,Deadline){auto i=fixture::cache.find({n,key});return i==fixture::cache.end()?CacheRead{CacheResult::Miss,{}}:CacheRead{CacheResult::Hit,i->second};}
CacheResult MemcachedStore::set(NodeId n,const std::string& key,const Bytes& v,Deadline){fixture::cache[{n,key}]=v;return CacheResult::Stored;}
CacheMetrics MemcachedStore::metrics()const{return {};}
const char* cache_result_name(CacheResult r){return r==CacheResult::Hit?"HIT":"MISS";}
// This (1,1,1,1) fixture uses repetition on both dimensions. Real encode and
// GF arithmetic have their own tests; this test checks the service's ordering.
CodecProfile JerasureCodec::profile(const CodingParameters& p)const{CodecProfile c;c.parameters=p;c.digest=sha256("repetition-service-test");return c;}
std::size_t hrkv_block_index(const CodingParameters& p,BlockCoordinate c){std::size_t i=c.column;for(unsigned r=0;r<c.row;++r)i+=p.columns_in_row(r);return i;}
ChunkRole hrkv_block_role(const CodingParameters&,BlockCoordinate c){return c.row?ChunkRole::ColumnParity:c.column?ChunkRole::RowParity:ChunkRole::Data;}
std::vector<Bytes> JerasureCodec::encode(const CodingParameters& p,const std::vector<Bytes>& data){return std::vector<Bytes>(p.block_count(),data.at(0));}
DecodePlan JerasureCodec::plan_decode(const CodingParameters& p,Version v,RepairAxis axis,BlockCoordinate target,std::uint64_t offset,std::uint64_t length,const std::vector<BlockCoordinate>& helpers)const{DecodePlan d;d.stripe_generation=v;d.axis=axis;d.target=target;d.offset_bytes=offset;d.length_bytes=length;d.helpers=helpers;d.coefficients.assign(helpers.size(),1);d.codec_profile_digest=profile(p).digest;return d;}
Bytes JerasureCodec::decode_interval(const CodingParameters&,Version,RepairAxis,BlockCoordinate,std::uint64_t,std::uint64_t,const std::vector<HelperSlice>& helpers){return helpers.at(0).value;}
class Backend final:public BackupBackend {
public:
    bool store(const nlohmann::json& e)override{++fixture::sql_writes;if(e.at("kind")=="object"){auto bytes=hex_decode(e.at("key").get<std::string>());Digest key{};std::copy(bytes.begin(),bytes.end(),key.begin());std::lock_guard<std::mutex> guard(fixture::backup_mutex);fixture::backups[key]=base64_decode(e.at("value_b64").get<std::string>());}return true;}
};
std::unique_ptr<BackupBackend> make_mysql_backup(const Config&){return std::make_unique<Backend>();}
CacheRead fetch_mysql_backup(const Config&,const ObjectIndex& i,Deadline){++fixture::sql_reads;std::lock_guard<std::mutex> guard(fixture::backup_mutex);auto b=fixture::backups.find(i.key_digest);return b==fixture::backups.end()?CacheRead{CacheResult::Miss,{}}:CacheRead{CacheResult::Hit,b->second};}
void initialize_mysql_backup(const Config&){}
bool check_mysql_backup(const Config&){return true;}
}
int main(){
    using namespace hrkv;using fixture::check;
    auto root=std::filesystem::temp_directory_path()/("hrkv-recovery-test-"+std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()));
    try{
        Config c;c.project_root=root;c.dataset_id=parse_id128("48524b56000040008000000000000002");c.ring={"sha256-u64be-v1",1,42,8};c.nodes={{0,NodeRole::Active,"127.0.0.1",12111},{1,NodeRole::Active,"127.0.0.1",12112},{2,NodeRole::Active,"127.0.0.1",12113}};c.objects.max_table_bytes=128;c.objects.max_key_bytes=128;c.objects.max_value_bytes=4;c.objects.max_objects=100;c.coding.enabled=true;c.coding.parameters={1,1,1,1,4,CodingLayout::HierarchicalDataOnly};c.grouping.enabled=true;c.grouping.value_bytes=4;c.encoding.cycle_budget_ms=1000;c.encoding.max_stripes_per_cycle=1;c.read.degraded_enabled=true;c.read.mysql_fallback_enabled=true;c.read.cache_refill_enabled=true;c.read.hrkv_budget_ms=1000;c.read.hrkv_max_helper_gets=16;
        ObjectIdentity identity{c.dataset_id,{'t'},{'k'}};Id128 id{};id[0]=1;auto deadline=[](){return std::chrono::steady_clock::now()+std::chrono::seconds(2);};
        {
            FoundationObjectService service(c);auto inserted=service.insert({id,identity,Bytes(4,'a')},deadline());check(inserted.status==Status::Ok,"insert failed");auto encoded=service.encode_pending(deadline());check(encoded.status==Status::Ok&&encoded.committed==1,"local encoding failed");
            auto read=service.read({id,identity},deadline());check(read.source==ReadSource::Cache&&fixture::sql_reads==0,"normal read queried SQL");
            const auto snapshot=load_local_metadata(c);check(snapshot.encoding.stripes.size()==1&&snapshot.encoding.stripes[0].committed,"repair snapshot did not record committed encoding");
            const auto& object=snapshot.directory.objects.at(0);fixture::cache.erase({object.location.actual_node,object_item_key(c.dataset_id,object.key_digest,object.object_version)});
            auto recovered=service.read({id,identity},deadline());check(recovered.status==Status::Ok&&recovered.source==ReadSource::Degraded&&recovered.value==Bytes(4,'a'),"cache loss did not reconstruct through coding");check(fixture::sql_reads==0,"coded recovery consulted SQL");
            // Wait for the asynchronous fixture sink, then prove a read refill
            // neither enqueues object backups nor updates SQL repair state.
            auto end=deadline();while(service.pending_persistence()&&std::chrono::steady_clock::now()<end)std::this_thread::sleep_for(std::chrono::milliseconds(2));check(service.pending_persistence()==0,"backup fixture did not drain");auto writes=fixture::sql_writes.load();
            fixture::cache.erase({object.location.actual_node,object_item_key(c.dataset_id,object.key_digest,object.object_version)});check(service.read({id,identity},deadline()).source==ReadSource::Degraded,"second coded read failed");std::this_thread::sleep_for(std::chrono::milliseconds(5));check(service.pending_persistence()==0&&fixture::sql_writes==writes,"coded read/writeback enqueued a SQL mutation");
            fixture::cache.clear();auto fallback=service.read({id,identity},deadline());check(fallback.status==Status::Ok&&fallback.source==ReadSource::Mysql&&fallback.value==Bytes(4,'a'),"last-resort backup fallback failed");check(fixture::sql_reads==1,"fallback read count incorrect");
            Id128 del{};del[0]=2;check(service.erase({del,identity},deadline()).status==Status::Ok,"delete failed");check(service.read({id,identity},deadline()).status==Status::NotFound&&fixture::sql_reads==1,"deleted object was resurrected from SQL");
            end=deadline();while(service.pending_persistence()&&std::chrono::steady_clock::now()<end)std::this_thread::sleep_for(std::chrono::milliseconds(2));
            writes=fixture::sql_writes.load();const auto journal_bytes=std::filesystem::file_size(local_metadata_path(c));
            {
                // The fallback reader may coexist with the writer, because it
                // owns neither the journal lock nor an asynchronous queue.
                FoundationObjectService fallback_reader(c,{},true);
                check(fallback_reader.pending_persistence()==0,"read-only recovery constructed a backup queue");
                check(fallback_reader.insert({id,identity,Bytes(4,'z')},deadline()).status==Status::UnsupportedOperation,"read-only recovery accepted a mutation");
                fixture::cache.clear();auto recovered_old=fallback_reader.recover(object,deadline());
                check(recovered_old.status==Status::Ok&&recovered_old.source==ReadSource::Mysql,"read-only block fallback could not recover a retained physical record");
                check(fixture::sql_reads==2&&fixture::sql_writes==writes,"read-only fallback wrote to SQL");
                check(std::filesystem::file_size(local_metadata_path(c))==journal_bytes,"read-only fallback updated local metadata");
            }

        }
        std::filesystem::remove_all(root);std::cout<<"cache, coded recovery, last-resort SQL fallback and isolated writeback: PASS\n";return 0;
    }catch(const std::exception&e){std::cerr<<e.what()<<'\n';std::filesystem::remove_all(root);return 1;}
}
