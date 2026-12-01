#include "worker_rpc.hpp"
#include <arpa/inet.h>
#include <cstring>
#include <iostream>
#include <stdexcept>
#include <sys/socket.h>
#include <thread>
#include <future>

using namespace hrkv;
namespace rpc=hrkv::worker_rpc;
namespace {
void require(bool condition,const char* message) { if(!condition) throw std::runtime_error(message); }
Deadline deadline() { return std::chrono::steady_clock::now()+std::chrono::seconds(10); }
void roundtrip(std::size_t size) {
    int sockets[2]; require(::socketpair(AF_UNIX,SOCK_STREAM|SOCK_NONBLOCK,0,sockets)==0,"socketpair");
    rpc::Socket source(sockets[0]),target(sockets[1]);
    int small=4096; require(setsockopt(source.fd,SOL_SOCKET,SO_SNDBUF,&small,sizeof(small))==0,"send buffer");
    Bytes input(size); for(std::size_t i=0;i<size;++i) input[i]=static_cast<std::uint8_t>(i);
    const rpc::Json metadata={{"request_id","binary-test"},{"length_bytes",size}};
    rpc::WireMetrics sent,received; std::exception_ptr failure;
    std::thread writer([&] { try { rpc::send(source.fd,metadata,deadline(),sent,&input); }
        catch(...) { failure=std::current_exception(); ::shutdown(source.fd,SHUT_RDWR); } });
    Bytes output; rpc::Json reply;
    try { reply=rpc::receive(target.fd,deadline(),received,&output); }
    catch(...) { ::shutdown(target.fd,SHUT_RDWR); writer.join(); throw; }
    writer.join(); if(failure) std::rethrow_exception(failure);
    require(reply==metadata && output==input,"binary contents including NUL and non-UTF8");
    require(sent.sent==12+metadata.dump().size()+size,"exact binary wire length");
    require(sent.sent==received.received && sent.sent_frame.bytes==received.received_frame.bytes,"peer byte agreement");
    require(sent.sent_frame.payload_bytes==size && received.received_frame.payload_bytes==size,"payload accounting");
    require(sent.sent_frame.metadata_bytes+size==sent.sent,"metadata accounting");
}
void reject(std::uint32_t magic,std::uint32_t json_length,std::uint32_t payload_length,bool accept_payload) {
    int sockets[2]; require(::socketpair(AF_UNIX,SOCK_STREAM|SOCK_NONBLOCK,0,sockets)==0,"socketpair");
    rpc::Socket source(sockets[0]),target(sockets[1]);
    std::uint32_t header[]={htonl(magic),htonl(json_length),htonl(payload_length)};
    require(::send(source.fd,header,sizeof(header),MSG_NOSIGNAL)==sizeof(header),"test header");
    rpc::WireMetrics wire; Bytes payload; bool rejected=false;
    try { rpc::receive(target.fd,deadline(),wire,accept_payload?&payload:nullptr); }
    catch(const ConfigError&) { rejected=true; }
    require(rejected && payload.empty(),"reject invalid frame before payload allocation");
}
void cooperative_compact() {
    const rpc::Json metadata={{"cooperative_protocol",rpc::cooperative_protocol},{"op","REPAIR_COOPERATIVE"},
        {"request_id","task"},{"branches",rpc::Json::array({{{"members",{{"format","fixed-v1"},{"count",32},{"records_b64","opaque"}}},
        {"@2","literal key"},{"@@2",nullptr},{"unicode","中文"},
        {"quote\"key","{\"request_id\":\"do not rewrite string values\"}"}}})}};
    const auto packed=rpc::compact_cooperative_json(metadata);
    require(packed.dump().size()<metadata.dump().size(),"compact metadata must save bytes");
    require(rpc::expand_cooperative_json(packed)==metadata,"canonical request fields and arbitrary literal keys survive");
    for(const auto& bad:std::vector<rpc::Json>{
            {{"compact_cooperative",4},{"message",rpc::Json::object()}},
            {{"compact_cooperative",3},{"message",{{"@999",1}}}},
            {{"compact_cooperative",3},{"message",{{"@02",1}}}},
            {{"compact_cooperative",3},{"message",{{"@2",1},{"request_id",2}}}}}) {
        bool rejected=false; try { rpc::expand_cooperative_json(bad); } catch(const ConfigError&) { rejected=true; }
        require(rejected,"reject unknown dictionary keys, aliases, collisions and versions");
        int pair[2]; require(::socketpair(AF_UNIX,SOCK_STREAM|SOCK_NONBLOCK,0,pair)==0,"socketpair");
        rpc::Socket sender(pair[0]),receiver(pair[1]); const auto body=bad.dump();
        std::uint32_t header[]={htonl(0x48524b32U),htonl(static_cast<std::uint32_t>(body.size())),0};
        require(::send(sender.fd,header,sizeof(header),MSG_NOSIGNAL)==sizeof(header),"compact test header");
        require(::send(sender.fd,body.data(),body.size(),MSG_NOSIGNAL)==static_cast<ssize_t>(body.size()),"compact test body");
        rejected=false; rpc::WireMetrics wire;
        try { rpc::receive(receiver.fd,deadline(),wire); } catch(const ConfigError&) { rejected=true; }
        require(rejected,"fast socket decoder rejects invalid compact metadata");
    }
    int sockets[2]; require(::socketpair(AF_UNIX,SOCK_STREAM|SOCK_NONBLOCK,0,sockets)==0,"socketpair");
    rpc::Socket source(sockets[0]),target(sockets[1]); rpc::WireMetrics sent,received;
    rpc::send(source.fd,metadata,deadline(),sent);
    const auto actual=rpc::receive(target.fd,deadline(),received);
    if(actual!=metadata) std::cerr<<"decoded="<<actual.dump()<<" expected="<<metadata.dump()<<'\n';
    require(actual==metadata,"transparent compact receive");
    require(received.compact_cooperative && sent.sent==12+packed.dump().size() && sent.sent==received.received,"actual compressed wire accounting");
    const rpc::Json packet={{"op","COOP_PACKET"},{"sequence",0},{"length_bytes",4}}; Bytes value={0,255,0,128},output;
    rpc::send(target.fd,packet,deadline(),received,&value);
    require(rpc::receive(source.fd,deadline(),sent,&output)==packet && output==value,"reverse stream keeps binary payload and compact mode");
}
void set_completion_before_final_reply() {
    int sockets[2]; require(::socketpair(AF_UNIX,SOCK_STREAM|SOCK_NONBLOCK,0,sockets)==0,"socketpair");
    rpc::Socket source(sockets[0]),target(sockets[1]); rpc::WireMetrics sent,received;
    const rpc::Json block={{"request_id","task"},{"dataset_id","dataset"},{"node_id",7},{"block_sha256","digest"},
        {"members",rpc::Json::array({1,2})}};
    const rpc::Json notice={{"rpc_version",1},{"op","SET_COMPLETE"},{"completion_protocol",rpc::completion_protocol},
        {"request_id","task"},{"dataset_id","dataset"},{"target_node_id",7},{"target_sha256","digest"},
        {"stored_objects",std::uint64_t(2)},{"clock_domain",rpc::clock_domain()},{"write_completed_ns",rpc::now_ns()}};
    std::promise<void> observed; auto gate=observed.get_future(); std::exception_ptr failure;
    const rpc::Json final={{"status","OK"},{"verified",true}};
    std::thread writer([&] {
        try {
            rpc::send(source.fd,notice,deadline(),sent);
            // Verification cannot finish until the reader observed SET. This
            // proves the completion is not synthesized from the final reply.
            require(gate.wait_for(std::chrono::seconds(2))==std::future_status::ready,"SET notification was delayed until verification");
            rpc::send(source.fd,final,deadline(),sent);
        } catch(...) { failure=std::current_exception(); ::shutdown(source.fd,SHUT_RDWR); }
    });
    rpc::Json reply;
    try { reply=rpc::receive_reply(target.fd,deadline(),received,nullptr,[&](const rpc::Json& event) {
        rpc::validate_set_complete(event,block); observed.set_value();
    }); } catch(...) { ::shutdown(target.fd,SHUT_RDWR);writer.join();throw; }
    writer.join();if(failure)std::rethrow_exception(failure);
    require(reply==final && received.set_complete==notice && received.set_complete_received_ns,"SET then final verification");
    require(received.received==sent.sent,"notification included in RPC accounting");
    auto wrong=notice;wrong["target_node_id"]=8;bool rejected=false;
    try { rpc::validate_set_complete(wrong,block); } catch(const ConfigError&) { rejected=true; }
    require(rejected,"SET notification target binding");
    auto scoped=block;scoped["members"]={{"format","sha256-v1"},{"sha256","commitment"}};
    rpc::validate_set_complete(notice,scoped);
    auto empty=notice;empty["stored_objects"]=std::uint64_t(0);rejected=false;
    try { rpc::validate_set_complete(empty,scoped); } catch(const ConfigError&) { rejected=true; }
    require(rejected,"scoped SET notification still requires stored objects");
    rpc::send(source.fd,notice,deadline(),sent);rpc::send(source.fd,notice,deadline(),sent);
    rpc::WireMetrics duplicate;rejected=false;
    try { rpc::receive_reply(target.fd,deadline(),duplicate); } catch(const ConfigError&) { rejected=true; }
    require(rejected,"duplicate completion is rejected");
}
}
int main() {
    try {
        roundtrip(0); roundtrip(256*1024); roundtrip(max_chunk_bytes);
        cooperative_compact();
        set_completion_before_final_reply();
        reject(4,2,0,true); // stale JSON-only framing
        reject(0x48524b32U,0,0,true);
        reject(0x48524b32U,2,max_chunk_bytes+1,true);
        reject(0x48524b32U,rpc::frame_limit,1,true);
        reject(0x48524b32U,2,1,false); // control path must never receive values
        std::cout<<"binary worker transport: PASS\n";
    } catch(const std::exception& error) { std::cerr<<error.what()<<'\n'; return 1; }
}
