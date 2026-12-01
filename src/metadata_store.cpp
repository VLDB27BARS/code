#include "hrkv/metadata_store.hpp"
#include "hrkv/hash.hpp"
#include <algorithm>
#include <fstream>
#include <map>
#include <stdexcept>
#ifndef _WIN32
#include <fcntl.h>
#include <sys/file.h>
#include <unistd.h>
#endif
namespace hrkv {
using Json=nlohmann::json;
namespace {
template<std::size_t N> std::array<std::uint8_t,N> fixed(const Json& j) {
    const auto b=hex_decode(j.get<std::string>()); if(b.size()!=N) throw ConfigError("Invalid local metadata identifier");
    std::array<std::uint8_t,N> out{};std::copy(b.begin(),b.end(),out.begin());return out;
}
Json identity_json(const ObjectIdentity& i) {return {{"dataset",hex_encode(i.dataset_id)},{"table",hex_encode(i.table)},{"key",hex_encode(i.key)}};}
ObjectIdentity identity(const Json& j) {return {fixed<16>(j.at("dataset")),hex_decode(j.at("table").get<std::string>()),hex_decode(j.at("key").get<std::string>())};}
Json location_json(const Location& l) {return {{"home",l.home_node},{"actual",l.actual_node},{"ring_epoch",l.ring_epoch},{"location_epoch",l.location_epoch}};}
Location location(const Json& j) {return {j.at("home"),j.at("actual"),j.at("ring_epoch"),j.at("location_epoch")};}
ObjectIndex object(const Json& j) {
    ObjectIndex i;i.identity=identity(j.at("identity"));i.key_digest=fixed<32>(j.at("digest"));i.object_version=j.at("version");
    i.value_length_bytes=j.at("length");i.value_digest=fixed<32>(j.at("sha256"));i.location=location(j.at("location"));
    i.cache_observation=CacheObservation::Present;
    if(!j.at("membership").is_null()) {const auto& m=j.at("membership");i.membership=ChunkMembership{fixed<16>(m.at("chunk")),m.at("generation"),m.at("offset")};}
    if(i.key_digest!=object_key_digest(i.identity.table,i.identity.key) || !i.object_version || !i.value_length_bytes) throw ConfigError("Corrupt object metadata");
    return i;
}
ObjectHead head(const Json& j) {
    ObjectHead h;h.identity=identity(j.at("identity"));h.physical_digest=fixed<32>(j.at("physical"));h.version=j.at("version");h.deleted=j.at("deleted");h.operation=j.at("operation");
    if(!j.at("request_id").is_null()) h.request_id=fixed<16>(j.at("request_id"));
    return h;
}
GroupedChunk group(const Json& j) {
    GroupedChunk g;auto& c=g.index;c.dataset_id=fixed<16>(j.at("dataset"));c.chunk_id=fixed<16>(j.at("chunk"));c.chunk_generation=j.at("generation");
    c.chunk_bytes=j.at("capacity");c.used_bytes=j.at("used");c.state=j.at("sealed").get<bool>()?ChunkState::Sealed:ChunkState::Open;
    c.padded_chunk_digest=fixed<32>(j.at("sha256"));c.location=location(j.at("location"));g.node_sequence=j.at("sequence");
    if(j.contains("members")) for(const auto& m:j.at("members")) c.members.push_back({fixed<32>(m.at("digest")),m.at("version"),m.at("offset"),m.at("length")});
    if(!j.at("stripe").is_null()) c.stripe_id=fixed<16>(j.at("stripe"));
    if(!j.at("coordinate").is_null()) c.coordinate=BlockCoordinate{j.at("coordinate").at("row"),j.at("coordinate").at("column")};
    return g;
}
EncodingStripe stripe(const Json& j) {
    EncodingStripe s;s.stripe_id=fixed<16>(j.at("stripe"));s.sequence=j.at("sequence");s.committed=j.at("committed");s.profile_digest=fixed<32>(j.at("profile"));
    s.attempts=j.value("attempts",std::uint64_t(0));s.last_error=j.value("error",std::string());
    for(const auto& b:j.at("blocks")) {EncodingBlock v;v.coordinate={b.at("row"),b.at("column")};v.role=static_cast<ChunkRole>(b.at("role").get<unsigned>());v.chunk_id=fixed<16>(b.at("chunk"));v.node_id=b.at("node");if(!b.at("sha256").is_null())v.digest=fixed<32>(b.at("sha256"));s.blocks.push_back(v);}return s;
}
Json header(const Config& c) {const auto& p=c.coding.parameters;return {{"op","header"},{"format",1},{"dataset",hex_encode(c.dataset_id)},{"topology",hex_encode(sha256(canonical_topology_json(c.ring,c.nodes)))},{"coding",{c.coding.enabled,p.k1,p.m1,p.k2,p.m2,p.chunk_bytes,static_cast<unsigned>(p.layout)}},{"grouping",{c.grouping.enabled,c.grouping.value_bytes}}};}
struct Replay {
    std::map<Digest,ObjectIndex> objects;std::map<Digest,ObjectHead> heads;std::map<Id128,GroupedChunk> groups;std::map<std::uint64_t,EncodingStripe> stripes;
    void apply(const Json& j) {
        const auto op=j.at("op").get<std::string>();
        if(op=="write") {
            auto i=object(j.at("object"));auto h=head(j.at("head"));
            if(i.membership) {
                auto g=group(j.at("group"));auto old=groups.find(g.index.chunk_id);
                if(old!=groups.end())g.index.members=std::move(old->second.index.members);
                if(g.index.members.empty() || g.index.members.back().key_digest!=i.key_digest) {
                    const auto offset=g.index.members.empty()?0:g.index.members.back().offset_bytes+g.index.members.back().length_bytes;
                    if(offset!=i.membership->offset_bytes || g.index.used_bytes!=offset+i.value_length_bytes)throw ConfigError("Noncontiguous local chunk metadata");
                    g.index.members.push_back({i.key_digest,i.object_version,i.membership->offset_bytes,i.value_length_bytes});
                }
                groups[g.index.chunk_id]=std::move(g);
            }
            objects[i.key_digest]=std::move(i);heads[object_key_digest(h.identity.table,h.identity.key)]=std::move(h);
        } else if(op=="head") {auto h=head(j.at("head"));heads[object_key_digest(h.identity.table,h.identity.key)]=std::move(h);}
        else if(op=="stripe") {auto s=stripe(j.at("stripe"));for(const auto& b:s.blocks)if(b.role==ChunkRole::Data){auto& c=groups.at(b.chunk_id).index;c.stripe_id=s.stripe_id;c.coordinate=b.coordinate;}stripes[s.sequence]=std::move(s);}
        else throw ConfigError("Unknown local metadata record");
    }
};
std::uint64_t read(const Config& c,Replay* state,std::uintmax_t* valid_bytes=nullptr) {
    const auto path=local_metadata_path(c);std::ifstream in(path,std::ios::binary);if(!in){if(std::filesystem::exists(path))throw ConfigError("Cannot read local metadata");return 0;}
    std::string line;std::uint64_t sequence=0;std::uintmax_t bytes=0;
    while(std::getline(in,line)) {
        // An unterminated final record is an interrupted append, not committed metadata.
        if(in.eof())break;
        const auto envelope=Json::parse(line);const auto& event=envelope.at("event");
        if(envelope.at("sequence").get<std::uint64_t>()!=sequence+1 || envelope.at("sha256")!=hex_encode(sha256(event.dump())))throw ConfigError("Local metadata journal integrity failure");
        if(!sequence) {if(event!=header(c))throw ConfigError("Local metadata configuration mismatch");}
        else if(state)state->apply(event);
        ++sequence;bytes+=line.size()+1;
    }
    if(valid_bytes)*valid_bytes=bytes;
    return sequence;
}
}
std::filesystem::path local_metadata_path(const Config& c) {return c.project_root/"runtime"/"metadata"/(hex_encode(c.dataset_id)+".jsonl");}
Json object_metadata_json(const ObjectIndex& i) {Json m=nullptr;if(i.membership)m={{"chunk",hex_encode(i.membership->chunk_id)},{"generation",i.membership->chunk_generation},{"offset",i.membership->offset_bytes}};return {{"identity",identity_json(i.identity)},{"digest",hex_encode(i.key_digest)},{"version",i.object_version},{"length",i.value_length_bytes},{"sha256",hex_encode(i.value_digest)},{"location",location_json(i.location)},{"membership",m}};}
Json head_metadata_json(const ObjectHead& h) {return {{"identity",identity_json(h.identity)},{"physical",hex_encode(h.physical_digest)},{"version",h.version},{"deleted",h.deleted},{"request_id",h.request_id?Json(hex_encode(*h.request_id)):Json(nullptr)},{"operation",h.operation}};}
Json chunk_metadata_json(const GroupedChunk& g,bool include_members) {const auto& c=g.index;Json members=Json::array();if(include_members)for(const auto& m:c.members)members.push_back({{"digest",hex_encode(m.key_digest)},{"version",m.object_version},{"offset",m.offset_bytes},{"length",m.length_bytes}});return {{"dataset",hex_encode(c.dataset_id)},{"chunk",hex_encode(c.chunk_id)},{"generation",c.chunk_generation},{"capacity",c.chunk_bytes},{"used",c.used_bytes},{"sealed",c.state==ChunkState::Sealed},{"sha256",hex_encode(c.padded_chunk_digest)},{"location",location_json(c.location)},{"sequence",g.node_sequence},{"stripe",c.stripe_id?Json(hex_encode(*c.stripe_id)):Json(nullptr)},{"coordinate",c.coordinate?Json{{"row",c.coordinate->row},{"column",c.coordinate->column}}:Json(nullptr)},{"members",std::move(members)}};}
Json stripe_metadata_json(const EncodingStripe& s) {Json blocks=Json::array();for(const auto& b:s.blocks)blocks.push_back({{"row",b.coordinate.row},{"column",b.coordinate.column},{"role",static_cast<unsigned>(b.role)},{"chunk",hex_encode(b.chunk_id)},{"node",b.node_id},{"sha256",b.digest?Json(hex_encode(*b.digest)):Json(nullptr)}});return {{"stripe",hex_encode(s.stripe_id)},{"sequence",s.sequence},{"committed",s.committed},{"profile",hex_encode(s.profile_digest)},{"attempts",s.attempts},{"error",s.last_error},{"blocks",std::move(blocks)}};}
MetadataSnapshot load_local_metadata(const Config& c) {
    Replay r;read(c,&r);MetadataSnapshot s;for(auto& e:r.objects)s.directory.objects.push_back(std::move(e.second));for(auto& e:r.groups)s.grouping.chunks.push_back(std::move(e.second));for(auto& e:r.stripes)s.encoding.stripes.push_back(std::move(e.second));for(auto& e:r.heads)s.heads.heads.push_back(std::move(e.second));return s;
}
struct LocalMetadataJournal::Impl {
    Config config;std::filesystem::path path;std::ofstream out;std::uint64_t sequence{};
#ifndef _WIN32
    int lock_fd{-1};
#else
    std::filesystem::path lock_path;
#endif
    explicit Impl(const Config& c):config(c),path(local_metadata_path(c)) {
        std::filesystem::create_directories(path.parent_path());
#ifndef _WIN32
        lock_fd=::open((path.string()+".lock").c_str(),O_CREAT|O_RDWR,0600);
        if(lock_fd<0 || flock(lock_fd,LOCK_EX|LOCK_NB)!=0){if(lock_fd>=0)::close(lock_fd);lock_fd=-1;throw ConfigError("Another coordinator owns this dataset");}
#else
        lock_path=path;lock_path+=".lock";if(!std::filesystem::create_directory(lock_path))throw ConfigError("Another coordinator owns this dataset");
#endif
        try {std::uintmax_t valid=0;sequence=read(c,nullptr,&valid);if(std::filesystem::exists(path)&&std::filesystem::file_size(path)!=valid)std::filesystem::resize_file(path,valid);out.open(path,std::ios::binary|std::ios::app);out.exceptions(std::ios::badbit|std::ios::failbit);if(!sequence)append(header(c));}
        catch(...){release();throw;}
    }
    void append(const Json& event){const auto next=sequence+1;out<<Json{{"sequence",next},{"sha256",hex_encode(sha256(event.dump()))},{"event",event}}.dump()<<'\n';out.flush();sequence=next;}
    void release(){
#ifndef _WIN32
        if(lock_fd>=0){flock(lock_fd,LOCK_UN);::close(lock_fd);lock_fd=-1;}
#else
        if(!lock_path.empty()){std::error_code e;std::filesystem::remove(lock_path,e);lock_path.clear();}
#endif
    }
    ~Impl(){release();}
};
LocalMetadataJournal::LocalMetadataJournal(const Config& c):impl_(std::make_unique<Impl>(c)){}
LocalMetadataJournal::~LocalMetadataJournal()=default;
void LocalMetadataJournal::append(const Json& event){impl_->append(event);}
}
