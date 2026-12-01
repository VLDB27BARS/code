#pragma once
#include "hrkv/config.hpp"
#include "hrkv/contracts.hpp"
#include "hrkv/hash.hpp"
#include "hrkv/limits.hpp"
#include <nlohmann/json.hpp>
#include <map>
#include <functional>
#include <stdexcept>

namespace hrkv::worker_rpc {
using Json=nlohmann::json;
// Wire v2: 12-byte HRK2/JSON-length/payload-length header, JSON metadata,
// then an optional raw binary payload. Control schemas remain version 1.
inline constexpr std::size_t frame_limit=max_worker_frame_bytes;
inline constexpr std::size_t wire_header_bytes=12;
inline constexpr const char* wire_format="hrkv-binary-v2";
inline constexpr const char* pipeline_protocol="parallel-scoped-v1";
inline constexpr const char* cooperative_protocol="scoped-stream-v3";
inline constexpr const char* completion_protocol="set-complete-v1";
inline constexpr const char* dual_pipeline_protocol="dual-pipeline-v1";
using Progress=std::function<void(const Json&)>;
struct Endpoint { NodeId node{}; std::string host; std::uint16_t port{}; };
struct Settings {
    std::uint32_t rpc_timeout_ms{}, repair_timeout_ms{};
    std::map<NodeId,Endpoint> endpoints;
};
class MissingMembers : public std::runtime_error {
public:
    explicit MissingMembers(const std::string& message="MEMBERS_MISSING"):std::runtime_error(message) {}
};
struct MembershipPreparation {
    Json job;
    Json events;
    std::uint64_t sent{},received{},elapsed_ns{},hits{},registered{},capacity_rejected{};
};
struct FrameMetrics {
    std::uint64_t first_ns{},last_ns{},bytes{},payload_bytes{},metadata_bytes{};
};
struct WireMetrics {
    std::uint64_t sent{}, received{}; FrameMetrics sent_frame,received_frame;
    bool compact_cooperative{};
    Json set_complete;
    std::uint64_t set_complete_received_ns{};
};
std::uint64_t now_ns();
const std::string& clock_domain();
Json frame_json(const FrameMetrics&);
struct Socket {
    int fd{-1};
    explicit Socket(int value=-1):fd(value) {}
    ~Socket();
    Socket(const Socket&)=delete;
    Socket& operator=(const Socket&)=delete;
};
Json parse(const std::string&,bool compact=false);
void fields(const Json&,std::initializer_list<const char*>);
std::uint64_t number(const Json&,std::uint64_t maximum=UINT64_MAX);
Digest digest(const Json&);
BlockCoordinate coordinate(const Json&);
Json coordinate_json(BlockCoordinate);
const char* role_name(ChunkRole);
Json membership_reference(const Json& members);
std::string membership_key(const Json& descriptor);
void prepare_memberships(const Json& full_job,const Settings&,Deadline,MembershipPreparation& output);
Digest plan_digest(const Json& job);
// Commit member lists in the plan, so peers can verify the same plan while
// receiving complete members only for their own storage block.
Json pipeline_manifest(const Json& job);
Json cooperative_manifest(const Json& job);
Json dual_pipeline_branch(const Json& job,std::size_t branch);
// Only metadata keys are shortened. Payloads, values, canonical request hashes
// and the expanded schemas used by validation/auditing remain unchanged.
Json compact_cooperative_json(const Json&);
Json expand_cooperative_json(const Json&);
Json without_payload(const Json& value);
Settings load_settings(const std::filesystem::path&,const Config&);
int listen(const std::string& host,std::uint16_t port);
int connect(const Endpoint&,Deadline);
// A control-only caller rejects unexpected payloads before allocating them.
Json receive(int,Deadline,WireMetrics&,Bytes* payload=nullptr);
void send(int,const Json&,Deadline,WireMetrics&,const Bytes* payload=nullptr);
// SET notification precedes post-write verification. The final reply remains
// mandatory: a notification alone never commits a repair or a successful trial.
void validate_set_complete(const Json&,const Json& target);
Json receive_reply(int,Deadline,WireMetrics&,Bytes* payload=nullptr,const Progress& progress={});
Json call(const Endpoint&,const Json&,Deadline,WireMetrics&,
          Bytes* response_payload=nullptr,const Bytes* request_payload=nullptr,const Progress& progress={});
}
