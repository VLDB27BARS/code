#include "hrkv/object_service.hpp"
#include "hrkv/hash.hpp"
#include <algorithm>
#include <chrono>
#include <iostream>
#include <fstream>
#include <limits>
#include <map>
#include <set>

using namespace hrkv;
using Json=nlohmann::json;
int main(int argc,char** argv){
    const auto begin=std::chrono::steady_clock::now();
    try{
        std::map<std::string,std::string> args;
        const std::set<std::string> allowed{"--config","--project-root","--stripe-id","--row","--column","--timeout-ms"};
        for(int i=1;i<argc;++i){std::string key=argv[i];if(!allowed.count(key)||i+1>=argc||args.count(key))throw ConfigError("Invalid fallback option");args.emplace(key,argv[++i]);}
        const auto root=args.count("--project-root")?std::filesystem::path(args.at("--project-root")):std::filesystem::current_path();
        auto config=load_config(args.count("--config")?std::filesystem::path(args.at("--config")):std::filesystem::path("configs/local.json"),root);
        auto number=[](const std::string& text)->std::uint32_t{if(text.empty()||text.find_first_not_of("0123456789")!=std::string::npos)throw ConfigError("Unsigned coordinate required");const auto n=std::stoull(text);if(n>std::numeric_limits<std::uint32_t>::max())throw ConfigError("Coordinate out of range");return static_cast<std::uint32_t>(n);};
        const auto stripe_id=parse_id128(args.at("--stripe-id"));const BlockCoordinate coordinate{number(args.at("--row")),number(args.at("--column"))};
        const auto timeout=args.count("--timeout-ms")?number(args.at("--timeout-ms")):config.proxy.request_timeout_ms;
        if(!timeout)throw ConfigError("Positive timeout required");
        const auto deadline=begin+std::chrono::milliseconds(timeout);
        // All metadata and original record identities come from the local
        // coordinator journal. No SQL metadata lookup or update is performed.
        const auto snapshot=load_local_metadata(config);
        const EncodingStripe* stripe=nullptr;const EncodingBlock* target=nullptr;
        for(const auto& s:snapshot.encoding.stripes)if(s.stripe_id==stripe_id&&s.committed){stripe=&s;for(const auto& b:s.blocks)if(b.coordinate.row==coordinate.row&&b.coordinate.column==coordinate.column)target=&b;}
        if(!stripe||!target||target->role!=ChunkRole::Data||!target->digest)throw ConfigError("Committed data block required for fallback");
        const ChunkIndex* chunk=nullptr;for(const auto& g:snapshot.grouping.chunks)if(g.index.chunk_id==target->chunk_id)chunk=&g.index;
        if(!chunk||chunk->state!=ChunkState::Sealed||chunk->used_bytes!=config.coding.parameters.chunk_bytes||chunk->location.actual_node!=target->node_id)throw ConfigError("Invalid fallback block metadata");
        std::map<Digest,const ObjectIndex*> objects;for(const auto& i:snapshot.directory.objects)objects.emplace(i.key_digest,&i);
        config.read.degraded_enabled=true;config.read.mysql_fallback_enabled=true;config.read.cache_refill_enabled=false;
        FoundationObjectService reader(config,{},true);
        std::vector<std::pair<std::string,Bytes>> restored;Bytes block;block.reserve(chunk->chunk_bytes);
        std::uint64_t mysql_reads=0,coded_reads=0;
        for(const auto& extent:chunk->members){
            if(extent.offset_bytes!=block.size())throw ConfigError("Invalid fallback member offset");
            const auto found=objects.find(extent.key_digest);
            if(found==objects.end()||found->second->object_version!=extent.object_version||found->second->value_length_bytes!=extent.length_bytes)throw ConfigError("Invalid fallback object metadata");
            auto response=reader.recover(*found->second,deadline);
            if(response.status!=Status::Ok){std::cout<<Json{{"status","UNAVAILABLE"},{"fallback_used",true},{"error","Object could not be recovered from coding or its asynchronous backup"},{"key_digest",hex_encode(extent.key_digest)}}.dump()<<std::endl;return 2;}
            if(response.source==ReadSource::Mysql)++mysql_reads;else if(response.source==ReadSource::Degraded)++coded_reads;
            block.insert(block.end(),response.value.begin(),response.value.end());
            restored.emplace_back(object_item_key(config.dataset_id,extent.key_digest,extent.object_version),std::move(response.value));
        }
        if(block.size()!=chunk->chunk_bytes||sha256(block)!=*target->digest)throw ConfigError("Recovered fallback block checksum mismatch");
        // Perform only the cache writeback. Repair never appends metadata,
        // creates an asynchronous backup queue, or records SQL task states.
        MemcachedStore cache(config);
        for(std::size_t begin_item=0;begin_item<restored.size();begin_item+=cache_batch_items){
            const auto end=std::min(restored.size(),begin_item+cache_batch_items);std::vector<CacheSetItem> batch;
            for(auto i=begin_item;i<end;++i){const auto& value=restored[i].second;batch.push_back({restored[i].first,std::string_view(reinterpret_cast<const char*>(value.data()),value.size())});}
            const auto replies=cache.set_many(target->node_id,batch,deadline);
            if(replies.size()!=batch.size()||std::any_of(replies.begin(),replies.end(),[](auto r){return r!=CacheResult::Stored;}))throw ConfigError("Target did not acknowledge fallback writeback");
        }
        const auto complete=std::chrono::steady_clock::now();
        std::ifstream boot("/proc/sys/kernel/random/boot_id");std::string boot_id;std::getline(boot,boot_id);
        std::cout<<Json{{"status","OK"},{"clock_domain",boot_id.empty()?"unavailable":"linux-monotonic:"+boot_id},{"fallback_used",true},{"recovery_source",mysql_reads?"MYSQL_FALLBACK":coded_reads?"EC_FALLBACK":"CACHE"},{"mysql_reads",mysql_reads},{"restored_objects",restored.size()},{"restored_bytes",block.size()},{"set_complete_received_ns",std::chrono::duration_cast<std::chrono::nanoseconds>(complete.time_since_epoch()).count()},{"coordinator_repair_ms",std::chrono::duration<double,std::milli>(complete-begin).count()}}.dump()<<std::endl;
        return 0;
    }catch(const std::exception& e){std::cerr<<Json{{"status","ERROR"},{"fallback_used",true},{"error",e.what()}}.dump()<<std::endl;return 2;}
}
