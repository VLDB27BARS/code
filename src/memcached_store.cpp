#include "hrkv/memcached_store.hpp"

#include <algorithm>
#include <array>
#include <cerrno>
#include <climits>
#include <cstring>
#include <netdb.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <stdexcept>
#include <sys/socket.h>
#include <sys/uio.h>
#include <set>
#include <unistd.h>

namespace hrkv {
namespace {
struct Failure { CacheResult result; };
[[noreturn]] void unavailable() { throw Failure{CacheResult::Unavailable}; }
[[noreturn]] void protocol_error() { throw Failure{CacheResult::ProtocolError}; }
bool valid_key(const std::string& key) {
    return !key.empty() && key.size() <= 250 && std::all_of(key.begin(), key.end(), [](unsigned char c) {
        return c >= 0x21 && c <= 0x7e;
    });
}
std::uint64_t decimal(const std::string& s, std::uint64_t maximum = UINT64_MAX) {
    if (s.empty()) protocol_error();
    std::uint64_t n = 0;
    for (unsigned char c : s) {
        if (c < '0' || c > '9' || n > (UINT64_MAX - (c-'0')) / 10) protocol_error();
        n = n * 10 + c-'0';
    }
    if (n > maximum) protocol_error();
    return n;
}
std::vector<std::string> fields(const std::string& line) {
    std::vector<std::string> result;
    std::size_t begin = 0;
    while (begin < line.size()) {
        auto end = line.find(' ',begin);
        auto field = line.substr(begin, end == std::string::npos ? end : end-begin);
        if (field.empty()) protocol_error();
        result.push_back(std::move(field));
        if (end == std::string::npos) return result;
        begin = end+1;
    }
    if (!line.empty() && line.back() == ' ') protocol_error();
    return result;
}
bool server_error(const std::string& line) {
    return line == "ERROR" || line.rfind("CLIENT_ERROR ",0) == 0 || line.rfind("SERVER_ERROR ",0) == 0;
}
void time_left(Deadline deadline) {
    if (std::chrono::steady_clock::now() >= deadline) unavailable();
}
void wait_socket(int fd, short events, Deadline deadline) {
    for (;;) {
        time_left(deadline);
        auto remaining = deadline - std::chrono::steady_clock::now();
        auto ms = std::chrono::duration_cast<std::chrono::milliseconds>(remaining).count();
        ms = std::max<std::int64_t>(1, std::min<std::int64_t>(ms+1,INT_MAX));
        pollfd p{fd,events,0};
        int rc = poll(&p,1,static_cast<int>(ms));
        if (rc < 0 && errno == EINTR) continue;
        if (rc <= 0 || (p.revents & POLLNVAL)) unavailable();
        time_left(deadline);
        // A final readable reply can coexist with POLLHUP. recv decides EOF.
        if (p.revents & (events | POLLERR | POLLHUP)) return;
    }
}
struct Address { sockaddr_storage address{}; socklen_t length{}; int family{}; };
struct Node {
    NodeConfig config;
    std::vector<Address> addresses;
    int fd{-1};
    std::string input;
    std::size_t offset{};
    CacheMetrics metrics;
};
struct SendPart { const char* data; std::size_t size; bool payload; };
} // namespace

struct MemcachedStore::Impl {
    Config config;
    std::map<NodeId,Node> nodes;
    CacheMetrics total;
    explicit Impl(const Config& c) : config(c) {
        if (c.memcached.protocol != "basic_text" || c.memcached.noreply || c.memcached.ttl_seconds != 0
            || !c.memcached.connect_timeout_ms || !c.memcached.operation_timeout_ms || !c.memcached.max_item_bytes)
            throw ConfigError("Unsupported Memcached settings");
        for (const auto& item : c.nodes) {
            Node node; node.config = item;
            addrinfo hints{}; hints.ai_family = AF_UNSPEC; hints.ai_socktype = SOCK_STREAM;
            hints.ai_protocol = IPPROTO_TCP; hints.ai_flags = AI_NUMERICSERV;
            addrinfo* resolved{};
            auto port = std::to_string(item.memcached_port);
            if (getaddrinfo(item.host.c_str(),port.c_str(),&hints,&resolved) == 0) {
                for (auto* a = resolved; a; a = a->ai_next) {
                    if (a->ai_addrlen > sizeof(sockaddr_storage)) continue;
                    Address address;
                    std::memcpy(&address.address,a->ai_addr,a->ai_addrlen);
                    address.length = a->ai_addrlen; address.family = a->ai_family;
                    node.addresses.push_back(address);
                }
                freeaddrinfo(resolved);
            }
            if (!nodes.emplace(item.id,std::move(node)).second) throw ConfigError("Duplicate cache node");
        }
    }
    ~Impl() { for (auto& entry : nodes) close(entry.second); }
    void count(Node& n, std::uint64_t CacheMetrics::* member, std::uint64_t amount=1) {
        total.*member += amount; n.metrics.*member += amount;
    }
    void close(Node& n) {
        if (n.fd >= 0) { ::close(n.fd); n.fd = -1; count(n,&CacheMetrics::connections_closed); }
        n.input.clear(); n.offset = 0;
    }
    Deadline budget(Deadline requested) const {
        return std::min(requested,std::chrono::steady_clock::now()+std::chrono::milliseconds(config.memcached.operation_timeout_ms));
    }
    void connect(Node& n, Deadline deadline) {
        time_left(deadline);
        if (n.fd >= 0) {
            if (n.offset != n.input.size()) protocol_error();
            char byte;
            auto rc = recv(n.fd,&byte,1,MSG_PEEK | MSG_DONTWAIT);
            if (rc > 0) protocol_error(); // delayed leftover response, never the next operation's reply
            if (rc == 0) close(n); // closed while idle; no new request was sent yet
            else if (rc < 0 && errno != EAGAIN && errno != EWOULDBLOCK && errno != EINTR) close(n);
        }
        if (n.fd >= 0) return;
        auto connect_deadline = std::min(deadline,std::chrono::steady_clock::now()+std::chrono::milliseconds(config.memcached.connect_timeout_ms));
        for (const auto& a : n.addresses) {
            time_left(connect_deadline);
            int fd = socket(a.family,SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC,IPPROTO_TCP);
            if (fd < 0) continue;
            n.fd = fd;
            int on = 1;
            if (setsockopt(fd,IPPROTO_TCP,TCP_NODELAY,&on,sizeof(on))) { ::close(fd); n.fd=-1; continue; }
            int rc = ::connect(fd,reinterpret_cast<const sockaddr*>(&a.address),a.length);
            if (rc < 0 && errno == EINPROGRESS) {
                try { wait_socket(fd,POLLOUT,connect_deadline); }
                catch (...) { ::close(fd); n.fd=-1; throw; }
                int error{}; socklen_t length=sizeof(error);
                rc = getsockopt(fd,SOL_SOCKET,SO_ERROR,&error,&length) == 0 && error == 0 ? 0 : -1;
            }
            if (rc == 0) { count(n,&CacheMetrics::connections_opened); return; }
            ::close(fd); n.fd=-1;
        }
        unavailable();
    }
    void send_bytes(Node& n, const void* data, std::size_t length, Deadline deadline, bool payload=false) {
        auto* next = static_cast<const char*>(data);
        while (length) {
            time_left(deadline);
            auto rc = send(n.fd,next,length,MSG_NOSIGNAL);
            if (rc < 0 && errno == EINTR) continue;
            if (rc < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) { wait_socket(n.fd,POLLOUT,deadline); continue; }
            if (rc <= 0) unavailable();
            count(n,&CacheMetrics::socket_sent_bytes,rc);
            if (payload) count(n,&CacheMetrics::set_payload_sent_bytes,rc);
            next += rc; length -= rc;
        }
    }
    void command(Node& n, const std::string& s, Deadline deadline) { send_bytes(n,s.data(),s.size(),deadline); }
    void send_parts(Node& n, std::vector<SendPart> parts, Deadline deadline) {
        std::size_t first=0;
        while(first<parts.size()) {
            while(first<parts.size() && !parts[first].size) ++first;
            if(first==parts.size()) break;
            time_left(deadline);
            std::array<iovec,cache_batch_items*3> vectors{};
            const auto count=std::min(vectors.size(),parts.size()-first);
            for(std::size_t i=0;i<count;++i)
                vectors[i]={const_cast<char*>(parts[first+i].data),parts[first+i].size};
            msghdr message{}; message.msg_iov=vectors.data(); message.msg_iovlen=count;
            const auto written=::sendmsg(n.fd,&message,MSG_NOSIGNAL);
            if(written<0 && errno==EINTR) continue;
            if(written<0 && (errno==EAGAIN || errno==EWOULDBLOCK)) { wait_socket(n.fd,POLLOUT,deadline); continue; }
            if(written<=0) unavailable();
            count_bytes(n,parts,first,static_cast<std::size_t>(written));
        }
    }
    void count_bytes(Node& n,std::vector<SendPart>& parts,std::size_t& first,std::size_t written) {
        count(n,&CacheMetrics::socket_sent_bytes,written);
        while(written) {
            auto& part=parts.at(first); const auto consumed=std::min(written,part.size);
            if(part.payload) count(n,&CacheMetrics::set_payload_sent_bytes,consumed);
            part.data+=consumed; part.size-=consumed; written-=consumed;
            if(!part.size) ++first;
        }
    }
    void fill(Node& n, Deadline deadline) {
        if (n.offset < n.input.size()) return;
        n.input.clear(); n.offset=0;
        char buffer[8192];
        for (;;) {
            time_left(deadline);
            auto rc = recv(n.fd,buffer,sizeof(buffer),0);
            if (rc < 0 && errno == EINTR) continue;
            if (rc < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) { wait_socket(n.fd,POLLIN,deadline); continue; }
            if (rc <= 0) unavailable();
            count(n,&CacheMetrics::socket_received_bytes,rc);
            n.input.assign(buffer,rc); return;
        }
    }
    std::string line(Node& n, Deadline deadline) {
        std::string result;
        for (;;) {
            time_left(deadline); fill(n,deadline);
            char ch = n.input[n.offset++];
            if (ch == '\n') {
                if (result.empty() || result.back() != '\r') protocol_error();
                result.pop_back();
                if (result.find_first_of("\r\n\0",0,3) != std::string::npos) protocol_error();
                return result;
            }
            auto byte=static_cast<unsigned char>(ch);
            if (ch!='\r' && (byte<0x20 || byte>0x7e)) protocol_error();
            result += ch;
            if (result.size() > 4096) protocol_error();
        }
    }
    void read_bytes(Node& n, void* target, std::size_t length, Deadline deadline, bool payload=false) {
        auto* next = static_cast<char*>(target);
        while (length) {
            time_left(deadline); fill(n,deadline);
            auto available = std::min(length,n.input.size()-n.offset);
            std::memcpy(next,n.input.data()+n.offset,available);
            if (payload) count(n,&CacheMetrics::get_payload_received_bytes,available);
            n.offset += available; next += available; length -= available;
        }
    }
    void finish(Node& n, Deadline deadline) {
        time_left(deadline);
        if (n.offset != n.input.size()) protocol_error();
        n.input.clear(); n.offset=0;
    }
    void outcome(Node& n, CacheResult r) {
        switch (r) {
        case CacheResult::Hit: count(n,&CacheMetrics::hits); break;
        case CacheResult::Miss: count(n,&CacheMetrics::misses); break;
        case CacheResult::Stored: count(n,&CacheMetrics::stored); break;
        case CacheResult::Rejected: count(n,&CacheMetrics::rejected); break;
        case CacheResult::Unavailable: count(n,&CacheMetrics::unavailable); break;
        case CacheResult::ProtocolError: count(n,&CacheMetrics::protocol_errors); break;
        }
    }
    std::map<std::string,std::string> stats(Node& n, const char* cmd, Deadline deadline) {
        command(n,cmd,deadline);
        std::map<std::string,std::string> result;
        std::size_t total_bytes=0;
        for (;;) {
            auto text = line(n,deadline);
            total_bytes += text.size()+2;
            if (total_bytes > 1024*1024 || result.size() > 4096) protocol_error();
            if (text == "END") { finish(n,deadline); return result; }
            if (server_error(text)) throw Failure{CacheResult::Rejected};
            if (text.rfind("STAT ",0) != 0) protocol_error();
            auto split = text.find(' ',5);
            if (split == std::string::npos || split == 5) protocol_error();
            auto key=text.substr(5,split-5), value=text.substr(split+1);
            if (!valid_key(key) || !result.emplace(key,value).second) protocol_error();
        }
    }
};

MemcachedStore::MemcachedStore(const Config& c) : impl_(std::make_unique<Impl>(c)) {}
MemcachedStore::~MemcachedStore() = default;
void MemcachedStore::disconnect(NodeId id) { auto it=impl_->nodes.find(id); if (it!=impl_->nodes.end()) impl_->close(it->second); }
CacheMetrics MemcachedStore::metrics() const { return impl_->total; }
CacheMetrics MemcachedStore::node_metrics(NodeId id) const {
    auto it=impl_->nodes.find(id); return it==impl_->nodes.end() ? CacheMetrics{} : it->second.metrics;
}
const char* cache_result_name(CacheResult r) {
    switch (r) {
    case CacheResult::Hit:return "HIT"; case CacheResult::Miss:return "MISS"; case CacheResult::Stored:return "STORED";
    case CacheResult::Unavailable:return "UNAVAILABLE"; case CacheResult::Rejected:return "REJECTED";
    case CacheResult::ProtocolError:return "PROTOCOL_ERROR";
    }
    return "PROTOCOL_ERROR";
}

CacheResult MemcachedStore::set(NodeId id, const std::string& key, const Bytes& value, Deadline requested) {
    auto& p=*impl_;
    auto it=p.nodes.find(id);
    if (it==p.nodes.end()) { ++p.total.set_calls; ++p.total.rejected; return CacheResult::Rejected; }
    auto& n=it->second; p.count(n,&CacheMetrics::set_calls);
    if (!valid_key(key) || value.size() > p.config.memcached.max_item_bytes) { p.outcome(n,CacheResult::Rejected); return CacheResult::Rejected; }
    auto deadline=p.budget(requested);
    CacheResult result;
    try {
        p.connect(n,deadline);
        p.command(n,"set "+key+" 0 0 "+std::to_string(value.size())+"\r\n",deadline);
        p.send_bytes(n,value.data(),value.size(),deadline,true);
        p.command(n,"\r\n",deadline);
        auto reply=p.line(n,deadline);
        if (reply == "STORED") result=CacheResult::Stored;
        else if (reply == "NOT_STORED" || server_error(reply)) throw Failure{CacheResult::Rejected};
        else protocol_error();
        p.finish(n,deadline);
    } catch (const Failure& error) { result=error.result; p.close(n); }
    p.outcome(n,result); return result;
}

CacheRead MemcachedStore::get(NodeId id, const std::string& key, Deadline requested) {
    auto& p=*impl_;
    auto it=p.nodes.find(id);
    if (it==p.nodes.end()) { ++p.total.get_calls; ++p.total.rejected; return {CacheResult::Rejected,{},0}; }
    auto& n=it->second; p.count(n,&CacheMetrics::get_calls);
    if (!valid_key(key)) { p.outcome(n,CacheResult::Rejected); return {CacheResult::Rejected,{},0}; }
    auto before=n.metrics.get_payload_received_bytes;
    auto deadline=p.budget(requested);
    CacheRead result;
    try {
        p.connect(n,deadline);
        p.command(n,"get "+key+"\r\n",deadline);
        p.count(n,&CacheMetrics::get_commands);
        auto reply=p.line(n,deadline);
        if (reply == "END") { p.finish(n,deadline); result.result=CacheResult::Miss; }
        else {
            if (server_error(reply)) throw Failure{CacheResult::Rejected};
            auto f=fields(reply);
            if (f.size()!=4 || f[0]!="VALUE" || f[1]!=key) protocol_error();
            if (decimal(f[2],UINT32_MAX)!=0) protocol_error(); // our object items always carry flags=0
            auto size=decimal(f[3],p.config.memcached.max_item_bytes);
            Bytes value(static_cast<std::size_t>(size));
            p.read_bytes(n,value.data(),value.size(),deadline,true);
            char trailer[2]; p.read_bytes(n,trailer,2,deadline);
            if (trailer[0]!='\r' || trailer[1]!='\n' || p.line(n,deadline)!="END") protocol_error();
            p.finish(n,deadline);
            result.result=CacheResult::Hit; result.value=std::move(value);
        }
    } catch (const Failure& error) { result.result=error.result; p.close(n); }
    result.returned_value_bytes=n.metrics.get_payload_received_bytes-before;
    p.outcome(n,result.result); return result;
}

std::vector<CacheRead> MemcachedStore::get_many(NodeId id,const std::vector<std::string>& keys,Deadline requested) {
    std::vector<CacheRead> results(keys.size());
    if(keys.empty()) return results;
    auto& p=*impl_; auto found=p.nodes.find(id);
    std::set<std::string> unique;
    bool valid=found!=p.nodes.end();
    for(const auto& key:keys) if(!valid_key(key) || !unique.insert(key).second) valid=false;
    if(found==p.nodes.end()) { p.total.get_calls+=keys.size(); p.total.rejected+=keys.size(); }
    else p.count(found->second,&CacheMetrics::get_calls,keys.size());
    if(!valid) {
        for(auto& result:results) { result.result=CacheResult::Rejected; if(found!=p.nodes.end()) p.outcome(found->second,result.result); }
        return results;
    }
    auto& n=found->second; const auto deadline=p.budget(requested);
    std::size_t begin=0,end=0;
    try {
        for(;begin<keys.size();begin=end) {
            end=std::min(keys.size(),begin+cache_batch_items);
            std::map<std::string,std::size_t> positions;
            std::string command="get";
            for(auto i=begin;i<end;++i) { command+=' '; command+=keys[i]; positions.emplace(keys[i],i); }
            command+="\r\n"; p.connect(n,deadline); p.command(n,command,deadline); p.count(n,&CacheMetrics::get_commands);
            for(auto i=begin;i<end;++i) results[i].result=CacheResult::Miss;
            for(;;) {
                const auto reply=p.line(n,deadline);
                if(reply=="END") { p.finish(n,deadline); break; }
                if(server_error(reply)) throw Failure{CacheResult::Rejected};
                const auto f=fields(reply);
                if(f.size()!=4 || f[0]!="VALUE" || decimal(f[2],UINT32_MAX)!=0) protocol_error();
                const auto position=positions.find(f[1]);
                if(position==positions.end() || results[position->second].result==CacheResult::Hit) protocol_error();
                const auto size=decimal(f[3],p.config.memcached.max_item_bytes);
                auto& result=results[position->second]; Bytes value(static_cast<std::size_t>(size));
                const auto before=n.metrics.get_payload_received_bytes;
                try { p.read_bytes(n,value.data(),value.size(),deadline,true); }
                catch(const Failure&) { result.returned_value_bytes=n.metrics.get_payload_received_bytes-before; throw; }
                result.returned_value_bytes=n.metrics.get_payload_received_bytes-before;
                char trailer[2]; p.read_bytes(n,trailer,2,deadline);
                if(trailer[0]!='\r' || trailer[1]!='\n') protocol_error();
                result.result=CacheResult::Hit; result.value=std::move(value);
            }
        }
    } catch(const Failure& error) {
        // Even complete values in an unfinished multi-get are untrusted until
        // END. Earlier, fully framed windows remain valid.
        for(auto i=begin;i<results.size();++i) { results[i].result=error.result; results[i].value.clear(); }
        p.close(n);
    }
    for(const auto& result:results) p.outcome(n,result.result);
    return results;
}

std::vector<CacheResult> MemcachedStore::set_many(NodeId id,const std::vector<CacheSetItem>& items,Deadline requested) {
    std::vector<CacheResult> results(items.size(),CacheResult::Unavailable);
    if(items.empty()) return results;
    auto& p=*impl_; auto found=p.nodes.find(id); bool valid=found!=p.nodes.end();
    for(const auto& item:items) if(!valid_key(item.key) || item.value.size()>p.config.memcached.max_item_bytes) valid=false;
    if(found==p.nodes.end()) { p.total.set_calls+=items.size(); p.total.rejected+=items.size(); }
    else p.count(found->second,&CacheMetrics::set_calls,items.size());
    if(!valid) {
        for(auto& result:results) { result=CacheResult::Rejected; if(found!=p.nodes.end()) p.outcome(found->second,result); }
        return results;
    }
    auto& n=found->second; const auto deadline=p.budget(requested);
    std::size_t begin=0;
    try {
        while(begin<items.size()) {
            std::size_t end=begin,bytes=0;
            while(end<items.size() && end-begin<cache_batch_items
                  && (end==begin || items[end].value.size()<=cache_batch_bytes-std::min(bytes,cache_batch_bytes)))
                bytes+=items[end++].value.size();
            std::vector<std::string> headers; headers.reserve(end-begin);
            std::vector<SendPart> parts; parts.reserve((end-begin)*3);
            for(auto i=begin;i<end;++i) {
                headers.push_back("set "+items[i].key+" 0 0 "+std::to_string(items[i].value.size())+"\r\n");
                parts.push_back({headers.back().data(),headers.back().size(),false});
                if(!items[i].value.empty()) parts.push_back({items[i].value.data(),items[i].value.size(),true});
                parts.push_back({"\r\n",2,false});
            }
            p.connect(n,deadline); p.send_parts(n,std::move(parts),deadline); p.count(n,&CacheMetrics::set_pipeline_batches);
            bool rejected=false;
            for(auto i=begin;i<end;++i) {
                const auto reply=p.line(n,deadline);
                if(reply=="STORED") results[i]=CacheResult::Stored;
                else if(reply=="NOT_STORED" || server_error(reply)) { results[i]=CacheResult::Rejected; rejected=true; }
                else protocol_error();
            }
            p.finish(n,deadline);
            if(rejected) { p.close(n); break; }
            begin=end;
        }
    } catch(const Failure& error) {
        // A malformed/incomplete reply window must never look wholly stored,
        // even if the peer sent STORED before an unexpected trailing frame.
        for(auto i=begin;i<results.size();++i) results[i]=error.result;
        p.close(n);
    }
    for(const auto result:results) p.outcome(n,result);
    return results;
}

CacheInspection MemcachedStore::inspect(NodeId id, Deadline requested) {
    auto& p=*impl_;
    auto it=p.nodes.find(id);
    if (it==p.nodes.end()) return {Status::InvalidArgument,"UNKNOWN_NODE",{},{},{},{}};
    auto& n=it->second; p.count(n,&CacheMetrics::inspection_calls);
    CacheInspection result;
    auto deadline=p.budget(requested);
    try {
        p.connect(n,deadline); p.command(n,"version\r\n",deadline);
        auto version=p.line(n,deadline);
        if (server_error(version)) throw Failure{CacheResult::Rejected};
        if (version.rfind("VERSION ",0)!=0 || version.size()<=8 || version.substr(8).find(' ')!=std::string::npos) protocol_error();
        result.version=version.substr(8); p.finish(n,deadline);
        result.settings=p.stats(n,"stats settings\r\n",deadline);
        result.stats=p.stats(n,"stats\r\n",deadline);
        auto match=[&](const char* key,std::uint64_t expected) {
            auto field=result.settings.find(key);
            if (field==result.settings.end()) result.mismatches.push_back(std::string(key)+"_MISSING");
            else if (decimal(field->second)!=expected) result.mismatches.push_back(std::string(key)+"_MISMATCH");
        };
        match("maxbytes",std::uint64_t(p.config.memcached.memory_mib_per_node)*1048576);
        match("item_size_max",p.config.memcached.max_item_bytes);
        match("tcpport",n.config.memcached_port);
        match("udpport",0);
        auto binding=result.settings.find("binding_protocol");
        if (binding==result.settings.end() || (binding->second!="ascii" && binding->second!="auto"))
            result.mismatches.push_back("binding_protocol_UNSUPPORTED");
        for (const char* field : {"auth_enabled_sasl","auth_enabled_ascii","ssl_enabled"}) {
            auto auth=result.settings.find(field);
            if (auth!=result.settings.end() && auth->second!="no") result.mismatches.push_back(std::string(field)+"_UNSUPPORTED");
        }
        if (result.stats.count("version") && result.stats.at("version")!=result.version) protocol_error();
        result.status=result.mismatches.empty() ? Status::Ok : Status::IntegrityError;
        if (result.status!=Status::Ok) result.error_code="CONFIGURATION_MISMATCH";
    } catch (const Failure& error) {
        p.close(n); p.outcome(n,error.result);
        result.status=error.result==CacheResult::Unavailable ? Status::BackendUnavailable : Status::IntegrityError;
        result.error_code=cache_result_name(error.result);
    }
    return result;
}
} // namespace hrkv
