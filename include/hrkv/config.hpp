#pragma once

#include "hrkv/model.hpp"

#include <filesystem>
#include <optional>
#include <stdexcept>
#include <string>
#include <vector>

namespace hrkv {

class ConfigError : public std::runtime_error {
public:
    using std::runtime_error::runtime_error;
};

struct NodeConfig {
    NodeId id{};
    NodeRole role{NodeRole::Active};
    std::string host;
    std::uint16_t memcached_port{};
};

struct RingConfig {
    std::string algorithm;
    std::uint64_t epoch{};
    std::uint64_t seed{};
    std::uint32_t virtual_nodes_per_node{};
};

struct ProxyConfig {
    std::string transport;
    std::uint32_t max_inflight{};
    std::uint32_t request_timeout_ms{};
    std::uint32_t max_line_bytes{};
};

struct MemcachedConfig {
    std::string protocol;
    std::uint32_t memory_mib_per_node{};
    std::uint32_t max_item_bytes{};
    std::uint32_t ttl_seconds{};
    std::uint32_t connect_timeout_ms{};
    std::uint32_t operation_timeout_ms{};
    bool noreply{};
};

struct MysqlConfig {
    std::string host;
    std::uint16_t port{};
    std::string database;
    std::string username_env;
    std::string password_env;
    std::uint32_t connect_timeout_ms{};
    std::uint32_t operation_timeout_ms{};
};

struct ObjectLimits {
    std::uint32_t max_table_bytes{};
    std::uint32_t max_key_bytes{};
    std::uint32_t max_value_bytes{};
    std::uint64_t max_objects{};
    // Immutable physical payload policy; logical versions live in ObjectHead.
    std::string version_policy;
    std::string ack_policy;
};

struct CodingConfig {
    bool enabled{};
    CodingParameters parameters;
    std::uint32_t example_value_bytes{};
    std::uint32_t example_objects_per_chunk{};
    std::string parity_layout;
};

struct ReadConfig {
    bool degraded_enabled{};
    bool mysql_fallback_enabled{};
    bool cache_refill_enabled{};
    std::string hrkv_policy{"column_first"};
    std::uint32_t hrkv_budget_ms{2000};
    std::uint32_t hrkv_max_helper_gets{64};
};

// Opt-in grouping, independent from hierarchical coding. Missing section means disabled.
struct GroupingConfig {
    bool enabled{false};
    std::uint32_t value_bytes{256};
    std::string seal_policy{"full_only"};
};
struct EncodingRuntimeConfig {
    std::uint32_t cycle_budget_ms{5000};
    std::uint32_t drain_budget_ms{30000};
    std::uint32_t max_stripes_per_cycle{1};
};

struct ReplayConfig {
    std::string mode;
    std::string trace_format;
    std::optional<std::filesystem::path> trace_path;
    bool verify_bytes{};
    std::uint64_t seed{};
};

struct ExperimentConfig {
    std::filesystem::path output_dir;
    bool capture_memcached_stats{};
    bool save_sanitized_config{};
};

struct Config {
    std::uint32_t config_version{};
    std::string phase;
    Id128 dataset_id{};
    std::filesystem::path project_root;
    ProxyConfig proxy;
    RingConfig ring;
    std::vector<NodeConfig> nodes;
    MemcachedConfig memcached;
    MysqlConfig mysql;
    ObjectLimits objects;
    CodingConfig coding;
    GroupingConfig grouping;
    EncodingRuntimeConfig encoding;
    ReadConfig read;
    ReplayConfig replay;
    ExperimentConfig experiment;
    // Paths are resolved; only credential VARIABLE NAMES are ever included.
    std::string sanitized_json;
};

struct MysqlCredentials {
    std::string username;
    std::string password;
};

// Relative config paths and paths inside the file are relative to project_root.
// Offline loading does not require credentials or contact either backend.
Config load_config(const std::filesystem::path& config_path,
                   const std::filesystem::path& project_root);
MysqlCredentials load_mysql_credentials(const MysqlConfig&);
std::string canonical_topology_json(const RingConfig&, const std::vector<NodeConfig>&);

}  // namespace hrkv
