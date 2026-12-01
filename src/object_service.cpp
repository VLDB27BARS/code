#include "hrkv/object_service.hpp"
#include "hrkv/hash.hpp"
#include "hrkv/hash_ring.hpp"
#include "hrkv/base64.hpp"
#include "hrkv/persistence.hpp"
#ifdef HRKV_HAVE_CODEC
#include "hrkv/hierarchical_codec.hpp"
#endif
#include <algorithm>
#include <limits>
#include <set>
#include <tuple>
namespace hrkv {
using Json=nlohmann::json;
namespace {
bool remaining(Deadline d){return std::chrono::steady_clock::now()<d;}
bool same(const ObjectIdentity& a,const ObjectIdentity& b){return a.dataset_id==b.dataset_id&&a.table==b.table&&a.key==b.key;}
Id128 chunk_id(const Id128& dataset,NodeId node,std::uint64_t sequence){auto d=sha256("hrkv1:chunk:"+hex_encode(dataset)+":"+std::to_string(node)+":"+std::to_string(sequence));Id128 out{};std::copy_n(d.begin(),16,out.begin());return out;}
}
struct FoundationObjectService::Impl {
    Config config;ConsistentHashRing ring;std::unique_ptr<CacheStore> owned_cache;CacheStore& cache;
    bool read_only{};std::unique_ptr<LocalMetadataJournal> journal;std::unique_ptr<AsyncPersistence> backup;
    std::map<Digest,ObjectIndex> directory;std::map<Digest,ObjectHead> heads;
    std::map<Id128,GroupedChunk> groups;EncodingLoad stripes{Status::Ok,{}};ServiceMetrics metrics;
    explicit Impl(const Config& c,std::unique_ptr<CacheStore> supplied,bool readonly):config(c),ring(c.ring,c.nodes),
        owned_cache(supplied?std::move(supplied):std::make_unique<MemcachedStore>(c)),cache(*owned_cache),read_only(readonly),journal(readonly?nullptr:std::make_unique<LocalMetadataJournal>(c)),backup(readonly?nullptr:std::make_unique<AsyncPersistence>(c)) {
        auto snapshot=load_local_metadata(c);
        for(auto& i:snapshot.directory.objects){if(!index_valid(i))throw ConfigError("Invalid local object metadata");directory.emplace(i.key_digest,std::move(i));}
        for(auto& h:snapshot.heads.heads){if(!logical_valid(h.identity)||!h.version||!directory.count(h.physical_digest)||!same(directory.at(h.physical_digest).identity,versioned_identity(h.identity,h.version)))throw ConfigError("Invalid local object head");heads.emplace(object_key_digest(h.identity.table,h.identity.key),std::move(h));}
        for(auto& g:snapshot.grouping.chunks)groups.emplace(g.index.chunk_id,std::move(g));
        stripes=std::move(snapshot.encoding);
    }
    bool logical_valid(const ObjectIdentity& i)const{return i.dataset_id==config.dataset_id&&!is_version_identity(i)&&!i.table.empty()&&!i.key.empty()&&i.table.size()<=config.objects.max_table_bytes&&i.key.size()<=config.objects.max_key_bytes;}
    bool index_valid(const ObjectIndex& i)const{return i.identity.dataset_id==config.dataset_id&&i.key_digest==object_key_digest(i.identity.table,i.identity.key)&&i.object_version==1&&!i.deleted&&i.value_length_bytes>0&&i.value_length_bytes<=config.objects.max_value_bytes&&i.location.home_node==ring.owner(routing_digest(i.identity))&&i.location.actual_node==i.location.home_node&&i.location.ring_epoch==ring.epoch()&&i.location.location_epoch==1;}
    CacheMetrics cache_metrics_now()const{auto* native=dynamic_cast<MemcachedStore*>(owned_cache.get());return native?native->metrics():CacheMetrics{};}
    bool store_cache(ObjectIndex& i,const Bytes& value,Deadline d){++metrics.cache_write_attempts;bool stored=cache.set(i.location.actual_node,object_item_key(config.dataset_id,i.key_digest,i.object_version),value,d)==CacheResult::Stored;if(stored)++metrics.cache_writes;return stored;}
    bool encoded_index(const ObjectIndex& i)const{if(!i.membership)return false;for(const auto& s:stripes.stripes)if(s.committed)for(const auto& b:s.blocks)if(b.role==ChunkRole::Data&&b.chunk_id==i.membership->chunk_id)return true;return false;}
    void persist(const std::string& kind,const std::string& key,Version version,const Json& metadata,const Bytes* value=nullptr){Json e={{"kind",kind},{"dataset",hex_encode(config.dataset_id)},{"key",key},{"version",version},{"metadata",metadata}};if(value)e["value_b64"]=base64_encode(*value);if(!backup)throw ConfigError("Read-only coordinator cannot persist mutations");backup->enqueue(e);}
    void persist_write(const ObjectIndex& i,const ObjectHead& h,const Bytes& value){
        persist("object",hex_encode(i.key_digest),i.object_version,object_metadata_json(i),&value);
        persist("head",hex_encode(object_key_digest(h.identity.table,h.identity.key)),h.version,head_metadata_json(h));
        if(i.membership){
            const auto& g=groups.at(i.membership->chunk_id);
            if(g.index.state==ChunkState::Sealed)persist("chunk",hex_encode(g.index.chunk_id),1,chunk_metadata_json(g));
            else{
                auto delta=chunk_metadata_json(g,false);
                delta["member"]={{"digest",hex_encode(i.key_digest)},{"version",i.object_version},{"offset",i.membership->offset_bytes},{"length",i.value_length_bytes}};
                persist("chunk",hex_encode(g.index.chunk_id)+":"+hex_encode(i.key_digest),1,delta);
            }
        }
    }
    GroupedChunk next_group(NodeId node,Deadline deadline){
        std::uint64_t sequence=0;
        for(const auto& entry:groups)if(entry.second.index.location.actual_node==node){sequence=std::max(sequence,entry.second.node_sequence);if(entry.second.index.state==ChunkState::Open){auto group=entry.second;if(group.open_value_bytes.size()!=group.index.used_bytes){group.open_value_bytes.clear();for(const auto& extent:group.index.members){const auto& i=directory.at(extent.key_digest);auto reply=cache.get(node,object_item_key(config.dataset_id,i.key_digest,i.object_version),deadline);if(reply.result!=CacheResult::Hit||reply.value.size()!=i.value_length_bytes||sha256(reply.value)!=i.value_digest)throw ConfigError("Open encoding buffer is unavailable");group.open_value_bytes.insert(group.open_value_bytes.end(),reply.value.begin(),reply.value.end());}}return group;}}
        GroupedChunk g;g.node_sequence=sequence+1;g.index.dataset_id=config.dataset_id;g.index.chunk_id=chunk_id(config.dataset_id,node,g.node_sequence);g.index.location={node,node,ring.epoch(),1};g.index.chunk_bytes=config.coding.parameters.chunk_bytes;return g;
    }
#include "degraded_read_impl.hpp"
};
FoundationObjectService::FoundationObjectService(const Config& c,std::unique_ptr<CacheStore> cache,bool readonly):impl_(std::make_unique<Impl>(c,std::move(cache),readonly)){}
FoundationObjectService::~FoundationObjectService()=default;
ServiceMetrics FoundationObjectService::metrics()const{return impl_->metrics;}
CacheMetrics FoundationObjectService::cache_metrics()const{return impl_->cache_metrics_now();}
std::uint64_t FoundationObjectService::directory_size()const{return impl_->directory.size();}
std::uint64_t FoundationObjectService::pending_persistence()const{return impl_->backup?impl_->backup->pending():0;}
GroupingLoad FoundationObjectService::grouping()const{GroupingLoad out{Status::Ok,{}};for(const auto& e:impl_->groups)out.chunks.push_back(e.second);std::sort(out.chunks.begin(),out.chunks.end(),[](const auto&a,const auto&b){return std::tie(a.index.location.actual_node,a.node_sequence)<std::tie(b.index.location.actual_node,b.node_sequence);});return out;}
EncodingLoad FoundationObjectService::encoding()const{return impl_->stripes;}
bool FoundationObjectService::encoded(const ObjectIdentity& identity)const{auto& p=*impl_;auto h=p.heads.find(object_key_digest(identity.table,identity.key));if(h==p.heads.end()||h->second.deleted||!same(h->second.identity,identity))return false;return p.encoded_index(p.directory.at(h->second.physical_digest));}
InsertResponse FoundationObjectService::insert(const InsertRequest& r,Deadline d){++impl_->metrics.insert_calls;auto out=write(r,d,false);if(out.status==Status::Ok)++impl_->metrics.inserts_ok;return out;}
InsertResponse FoundationObjectService::update(const InsertRequest& r,Deadline d){++impl_->metrics.update_calls;auto out=write(r,d,true);if(out.status==Status::Ok)++impl_->metrics.updates_ok;return out;}
InsertResponse FoundationObjectService::write(const InsertRequest& request,Deadline deadline,bool updating){
    auto& p=*impl_;InsertResponse out;
    if(p.read_only){out.status=Status::UnsupportedOperation;return out;}
    if(!p.logical_valid(request.identity)||request.value.empty()||request.value.size()>p.config.objects.max_value_bytes||(p.config.grouping.enabled&&request.value.size()!=p.config.grouping.value_bytes)){out.status=Status::InvalidArgument;return out;}
    if(!remaining(deadline))return out;
    const auto logical=object_key_digest(request.identity.table,request.identity.key);auto found=p.heads.find(logical);
    const std::optional<ObjectHead> previous=found==p.heads.end()?std::optional<ObjectHead>{}:found->second;
    const auto operation=updating?"UPDATE":"INSERT";const bool replay=previous&&previous->request_id&&*previous->request_id==request.request_id;
    if(previous&&!same(previous->identity,request.identity)){out.status=Status::IntegrityError;return out;}
    if(replay){const auto& old=p.directory.at(previous->physical_digest);if(previous->deleted||previous->operation!=operation||old.value_digest!=sha256(request.value)||old.value_length_bytes!=request.value.size()){out.status=Status::IdempotencyConflict;return out;}try{p.persist_write(old,*previous,request.value);}catch(const std::exception&){out.status=Status::CommitUnknown;return out;}out.status=Status::Ok;out.object_version=previous->version;out.node_id=old.location.actual_node;out.membership=old.membership;out.encoded=p.encoded_index(old);out.cache_written=true;out.replayed=true;++p.metrics.replays;return out;}
    if(updating&&(!previous||previous->deleted)){out.status=Status::NotFound;return out;}
    if(!updating&&previous&&!previous->deleted){out.status=Status::AlreadyExists;return out;}
    if(p.directory.size()>=p.config.objects.max_objects||(previous&&previous->version==std::numeric_limits<Version>::max())){out.status=Status::ResourceExhausted;return out;}
    auto version=previous?previous->version+1:1;auto physical=versioned_identity(request.identity,version);auto digest=object_key_digest(physical.table,physical.key);
    while(p.directory.count(digest)){if(version==std::numeric_limits<Version>::max()){out.status=Status::ResourceExhausted;return out;}physical=versioned_identity(request.identity,++version);digest=object_key_digest(physical.table,physical.key);}
    const auto node=p.ring.owner(logical);ObjectIndex i;i.identity=physical;i.key_digest=digest;i.value_length_bytes=request.value.size();i.value_digest=sha256(request.value);i.location={node,node,p.ring.epoch(),1};i.cache_observation=CacheObservation::Present;
    std::optional<GroupedChunk> group;
    try{if(p.config.grouping.enabled){group=p.next_group(node,deadline);auto& c=group->index;i.membership=ChunkMembership{c.chunk_id,1,c.used_bytes};c.members.push_back({digest,1,c.used_bytes,request.value.size()});c.used_bytes+=request.value.size();group->open_value_bytes.insert(group->open_value_bytes.end(),request.value.begin(),request.value.end());if(c.used_bytes==c.chunk_bytes){c.state=ChunkState::Sealed;c.padded_chunk_digest=sha256(group->open_value_bytes);Bytes{}.swap(group->open_value_bytes);}}}catch(const std::exception&){return out;}
    if(!p.store_cache(i,request.value,deadline))return out;
    ObjectHead h{request.identity,digest,version,false,request.request_id,operation};
    Json event={{"op","write"},{"object",object_metadata_json(i)},{"head",head_metadata_json(h)}};
    if(group){event["group"]=chunk_metadata_json(*group,false);}
    try{p.journal->append(event);}catch(const std::exception&){return out;}
    p.directory[digest]=i;p.heads[logical]=h;if(group)p.groups[group->index.chunk_id]=*group;
    // These calls append to a local asynchronous outbox; no SQL is performed here.
    try{p.persist_write(i,h,request.value);}catch(const std::exception&){out.status=Status::CommitUnknown;return out;}
    out.status=Status::Ok;out.object_version=version;out.node_id=node;out.cache_written=true;out.membership=i.membership;return out;
}
InsertResponse FoundationObjectService::erase(const ReadRequest& request,Deadline deadline){
    auto& p=*impl_;++p.metrics.delete_calls;InsertResponse out;if(p.read_only){out.status=Status::UnsupportedOperation;return out;}if(!p.logical_valid(request.identity)){out.status=Status::InvalidArgument;return out;}if(!remaining(deadline))return out;
    auto digest=object_key_digest(request.identity.table,request.identity.key);auto found=p.heads.find(digest);if(found==p.heads.end()){out.status=Status::NotFound;return out;}auto h=found->second;
    if(!same(h.identity,request.identity)){out.status=Status::IntegrityError;return out;}
    if(h.deleted){out.status=h.request_id&&*h.request_id==request.request_id?Status::Ok:Status::NotFound;out.replayed=out.status==Status::Ok;out.object_version=h.version;if(out.replayed)try{p.persist("head",hex_encode(digest),h.version,head_metadata_json(h));}catch(const std::exception&){out.status=Status::CommitUnknown;}return out;}
    if(h.request_id&&*h.request_id==request.request_id){out.status=Status::IdempotencyConflict;return out;}
    h.deleted=true;h.request_id=request.request_id;h.operation="DELETE";
    try{p.journal->append({{"op","head"},{"head",head_metadata_json(h)}});p.heads[digest]=h;p.persist("head",hex_encode(digest),h.version,head_metadata_json(h));}catch(const std::exception&){out.status=Status::CommitUnknown;return out;}
    out.status=Status::Ok;out.object_version=h.version;out.node_id=p.directory.at(h.physical_digest).location.actual_node;++p.metrics.deletes_ok;return out;
}
ReadResponse FoundationObjectService::read(const ReadRequest& request,Deadline deadline){
    auto& p=*impl_;++p.metrics.read_calls;ReadResponse out;if(!p.logical_valid(request.identity)){out.status=Status::InvalidArgument;return out;}
    auto h=p.heads.find(object_key_digest(request.identity.table,request.identity.key));if(h==p.heads.end()||h->second.deleted){++p.metrics.not_found;out.status=Status::NotFound;return out;}if(!same(h->second.identity,request.identity)){out.status=Status::IntegrityError;return out;}
    out=recover(p.directory.at(h->second.physical_digest),deadline);
    if(out.status==Status::Ok)out.object_version=h->second.version;
    return out;
}
ReadResponse FoundationObjectService::recover(const ObjectIndex& requested,Deadline deadline){
    auto& p=*impl_;ReadResponse out;
    const auto found=p.directory.find(requested.key_digest);
    if(found==p.directory.end()||!same(found->second.identity,requested.identity)){out.status=Status::NotFound;return out;}
    const auto i=found->second;
    out.object_version=i.object_version;out.node_id=i.location.actual_node;
    if(!remaining(deadline))return out;
    auto cached=p.cache.get(i.location.actual_node,object_item_key(p.config.dataset_id,i.key_digest,i.object_version),deadline);
    if(cached.result==CacheResult::Hit&&cached.value.size()==i.value_length_bytes&&sha256(cached.value)==i.value_digest){++p.metrics.cache_reads;out.status=Status::Ok;out.source=ReadSource::Cache;out.value=std::move(cached.value);return out;}
    if(cached.result==CacheResult::Hit)++p.metrics.cache_corrupt;else if(cached.result==CacheResult::Miss)++p.metrics.cache_misses;else ++p.metrics.cache_errors;
    // Always exhaust the configured code's recovery alternatives before SQL.
    if(p.config.coding.enabled&&p.config.read.degraded_enabled){Bytes value;out.degraded_read=p.recover_degraded(i,deadline,value);p.count_degraded(*out.degraded_read);if(out.degraded_read->success){out.status=Status::Ok;out.source=ReadSource::Degraded;out.value=std::move(value);auto copy=i;p.refill(copy,out.value,deadline,out);return out;}}
    else if(p.config.coding.enabled){return out;}
    if(!p.config.read.mysql_fallback_enabled||!remaining(deadline))return out;
    ++p.metrics.mysql_lookup_calls;auto backup=p.backup?p.backup->fetch_value(i,deadline):AsyncPersistence::read_backup(p.config,i,deadline);
    if(backup.result!=CacheResult::Hit)return out;
    if(backup.value.size()!=i.value_length_bytes||sha256(backup.value)!=i.value_digest){out.status=Status::IntegrityError;return out;}
    out.status=Status::Ok;out.source=ReadSource::Mysql;out.value=std::move(backup.value);++p.metrics.mysql_reads;p.metrics.mysql_value_bytes+=out.value.size();if(out.degraded_read)++p.metrics.hrkv_fallbacks;auto copy=i;p.refill(copy,out.value,deadline,out);return out;
}
EncodingResult FoundationObjectService::encode_pending(Deadline requested){
    auto& p=*impl_;EncodingResult result;if(p.read_only){result.status=Status::UnsupportedOperation;return result;}if(!p.config.coding.enabled)return result;
#ifdef HRKV_HAVE_CODEC
    const auto begin=std::chrono::steady_clock::now();const auto deadline=std::min(requested,begin+std::chrono::milliseconds(p.config.encoding.cycle_budget_ms));
    try{for(std::uint32_t cycle=0;cycle<p.config.encoding.max_stripes_per_cycle&&remaining(deadline);++cycle){
        auto pending=std::find_if(p.stripes.stripes.begin(),p.stripes.stripes.end(),[](const auto& s){return !s.committed;});
        if(pending==p.stripes.stripes.end()){
            std::set<Id128> assigned;for(const auto& s:p.stripes.stripes)for(const auto& b:s.blocks)if(b.role==ChunkRole::Data)assigned.insert(b.chunk_id);
            std::vector<const GroupedChunk*> available;for(const auto& e:p.groups)if(e.second.index.state==ChunkState::Sealed&&!assigned.count(e.first))available.push_back(&e.second);
            std::sort(available.begin(),available.end(),[](auto*a,auto*b){return std::tie(a->node_sequence,a->index.location.actual_node)<std::tie(b->node_sequence,b->index.location.actual_node);});
            const auto& coding=p.config.coding.parameters;std::vector<const GroupedChunk*> selected;std::set<NodeId> used;
            for(auto* g:available){if(used.insert(g->index.location.actual_node).second)selected.push_back(g);if(selected.size()==std::size_t(coding.k1)*coding.k2)break;}
            if(selected.size()!=std::size_t(coding.k1)*coding.k2)break;
            std::vector<NodeId> parity;for(const auto& n:p.config.nodes)if(n.role==NodeRole::Active&&!used.count(n.id))parity.push_back(n.id);std::sort(parity.begin(),parity.end());
            EncodingStripe s;s.sequence=p.stripes.stripes.size()+1;s.stripe_id=encoding_stripe_id(p.config.dataset_id,s.sequence);s.profile_digest=JerasureCodec{}.profile(coding).digest;
            std::size_t next=0;for(std::uint32_t r=0;r<coding.k2+coding.m2;++r)for(std::uint32_t c=0;c<coding.columns_in_row(r);++c){EncodingBlock b;b.coordinate={r,c};b.role=hrkv_block_role(coding,b.coordinate);if(b.role==ChunkRole::Data){const auto& g=*selected.at(r*coding.k1+c);b.chunk_id=g.index.chunk_id;b.node_id=g.index.location.actual_node;b.digest=g.index.padded_chunk_digest;}else{b.chunk_id=encoding_parity_id(p.config.dataset_id,s.stripe_id,b.coordinate);b.node_id=parity.at(next++);}s.blocks.push_back(b);}
            p.journal->append({{"op","stripe"},{"stripe",stripe_metadata_json(s)}});p.persist("stripe",hex_encode(s.stripe_id),1,stripe_metadata_json(s));p.stripes.stripes.push_back(s);pending=std::prev(p.stripes.stripes.end());
            for(const auto& b:s.blocks)if(b.role==ChunkRole::Data){auto& g=p.groups.at(b.chunk_id);g.index.stripe_id=s.stripe_id;g.index.coordinate=b.coordinate;p.persist("chunk",hex_encode(b.chunk_id),1,chunk_metadata_json(g));}
        }
        auto s=*pending;++s.attempts;++result.attempted;result.stripe_id=s.stripe_id;const auto& coding=p.config.coding.parameters;std::vector<Bytes> data(coding.k1*coding.k2);
        for(const auto& b:s.blocks)if(b.role==ChunkRole::Data){auto& bytes=data.at(b.coordinate.row*coding.k1+b.coordinate.column);const auto& chunk=p.groups.at(b.chunk_id).index;for(const auto& m:chunk.members){const auto& i=p.directory.at(m.key_digest);if(m.offset_bytes!=bytes.size())throw ConfigError("Encoding extent mismatch");auto v=p.cache.get(b.node_id,object_item_key(p.config.dataset_id,i.key_digest,i.object_version),deadline);if(v.result!=CacheResult::Hit||v.value.size()!=i.value_length_bytes||sha256(v.value)!=i.value_digest){result.status=Status::BackendUnavailable;break;}bytes.insert(bytes.end(),v.value.begin(),v.value.end());}if(result.status!=Status::Ok)break;if(bytes.size()!=coding.chunk_bytes||!b.digest||sha256(bytes)!=*b.digest)throw ConfigError("Encoding block mismatch");}
        if(result.status==Status::Ok){auto encoded=JerasureCodec{}.encode(coding,data);for(auto& b:s.blocks){const auto& value=encoded.at(hrkv_block_index(coding,b.coordinate));b.digest=sha256(value);if(b.role!=ChunkRole::Data){if(p.cache.set(b.node_id,parity_item_key(p.config.dataset_id,s.stripe_id,b.coordinate),value,deadline)!=CacheResult::Stored){result.status=Status::BackendUnavailable;break;}++result.parity_writes;}++result.verified_blocks;}}
        s.committed=result.status==Status::Ok;s.last_error=s.committed?"":status_name(result.status);if(s.committed){s.attempts=0;++result.committed;}
        p.journal->append({{"op","stripe"},{"stripe",stripe_metadata_json(s)}});*pending=s;p.persist("stripe",hex_encode(s.stripe_id),1,stripe_metadata_json(s));if(result.status!=Status::Ok)break;
    }}catch(const std::exception&){result.status=Status::IntegrityError;}
    result.elapsed_us=std::chrono::duration_cast<std::chrono::microseconds>(std::chrono::steady_clock::now()-begin).count();result.budget_exhausted=!remaining(deadline);return result;
#else
    (void)requested;result.status=Status::UnsupportedOperation;return result;
#endif
}
EncodingResult FoundationObjectService::drain(Deadline deadline){EncodingResult total;while(remaining(deadline)){auto r=encode_pending(deadline);total.status=r.status;total.attempted+=r.attempted;total.committed+=r.committed;total.parity_writes+=r.parity_writes;total.verified_blocks+=r.verified_blocks;total.elapsed_us+=r.elapsed_us;if(r.status!=Status::Ok||!r.attempted)break;}total.budget_exhausted=!remaining(deadline);return total;}
}
