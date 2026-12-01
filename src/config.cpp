#include "hrkv/config.hpp"
#include "hrkv/limits.hpp"
#include "hrkv/hash.hpp"

#include <nlohmann/json.hpp>

#include <algorithm>
#include <cstdlib>
#include <fstream>
#include <limits>
#include <set>

namespace hrkv {
namespace {

using Json = nlohmann::json;
constexpr std::size_t max_config_bytes = 1048576;
constexpr auto u32_max = std::numeric_limits<std::uint32_t>::max();

[[noreturn]] void invalid(const std::string& path, const std::string& reason) {
    throw ConfigError(path + ": " + reason);
}

void fields(const Json& object, const std::string& path,
            std::initializer_list<const char*> expected) {
    if (!object.is_object()) invalid(path, "must be an object");
    const std::set<std::string> allowed(expected.begin(), expected.end());
    for (const auto& item : object.items()) {
        if (!allowed.count(item.key())) invalid(path, "unknown field: " + item.key());
    }
    for (const auto& key : allowed) {
        if (!object.contains(key)) invalid(path + "." + key, "required field is missing");
    }
}

std::uint64_t number(const Json& value, const std::string& path,
                     std::uint64_t minimum = 1, std::uint64_t maximum = u32_max) {
    if (!value.is_number_unsigned()) invalid(path, "must be an unsigned JSON integer");
    const auto result = value.get<std::uint64_t>();
    if (result < minimum || result > maximum) invalid(path, "outside the allowed range");
    return result;
}

std::string text(const Json& value, const std::string& path, std::size_t maximum = 4096) {
    if (!value.is_string()) invalid(path, "must be a string");
    auto result = value.get<std::string>();
    if (result.empty() || result.size() > maximum || result.find('\0') != std::string::npos) {
        invalid(path, "must be nonempty, bounded, and contain no NUL");
    }
    return result;
}

bool boolean(const Json& value, const std::string& path) {
    if (!value.is_boolean()) invalid(path, "must be a JSON boolean");
    return value.get<bool>();
}

void same(const std::string& actual, const char* expected, const std::string& path) {
    if (actual != expected) invalid(path, "unsupported value");
}

void require(bool condition, const std::string& path, const std::string& reason) {
    if (!condition) invalid(path, reason);
}

bool identifier(const std::string& value) {
    auto first = [](unsigned char c) {
        return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || c == '_';
    };
    if (!first(static_cast<unsigned char>(value.front()))) return false;
    return std::all_of(value.begin(), value.end(), [&](unsigned char c) {
        return first(c) || (c >= '0' && c <= '9');
    });
}

std::string host(const Json& value, const std::string& path) {
    auto result = text(value, path, 255);
    require(std::none_of(result.begin(), result.end(), [](unsigned char c) {
        return c <= 32 || c == 127;
    }), path, "must not contain whitespace or control bytes");
    return result;
}

std::filesystem::path resolve_path(const std::string& value, const std::filesystem::path& root) {
    const std::filesystem::path path(value);
    return (path.is_absolute() ? path : root / path).lexically_normal();
}

Json read_json(const std::filesystem::path& path) {
    std::ifstream file(path, std::ios::binary);
    if (!file) throw ConfigError("cannot open configuration file: " + path.string());
    std::string input(max_config_bytes + 1, '\0');
    file.read(input.data(), static_cast<std::streamsize>(input.size()));
    const auto count = static_cast<std::size_t>(file.gcount());
    if (file.bad()) throw ConfigError("cannot read configuration file");
    if (count > max_config_bytes) throw ConfigError("configuration exceeds 1 MiB limit");
    input.resize(count);
    std::vector<std::set<std::string>> object_keys;
    auto callback = [&](int depth, Json::parse_event_t event, Json& parsed) {
        if (depth > 16) throw ConfigError("configuration exceeds JSON depth limit");
        if (event == Json::parse_event_t::object_start) object_keys.emplace_back();
        if (event == Json::parse_event_t::key) {
            if (!object_keys.back().insert(parsed.get<std::string>()).second) {
                throw ConfigError("duplicate JSON field");
            }
        }
        if (event == Json::parse_event_t::object_end) object_keys.pop_back();
        return true;
    };
    try {
        return Json::parse(input, callback);
    } catch (const Json::parse_error& error) {
        // Do not echo malformed input: it could contain a mistakenly saved password.
        throw ConfigError("invalid JSON syntax at byte " + std::to_string(error.byte));
    } catch (const Json::exception&) {
        throw ConfigError("invalid JSON value");
    }
}

}  // namespace

Config load_config(const std::filesystem::path& config_path,
                   const std::filesystem::path& project_root) {
    Config c;
    c.project_root = std::filesystem::absolute(project_root).lexically_normal();
    auto j = read_json(resolve_path(config_path.string(), c.project_root));
    // Normalize only for validation; preserve old sanitized configurations.
    const bool had_grouping = j.contains("grouping");
    const bool had_encoding = j.contains("encoding");
    const bool had_hrkv_policy = j.at("read").contains("hrkv_policy");
    const bool had_hrkv_budget = j.at("read").contains("hrkv_budget_ms");
    const bool had_hrkv_gets = j.at("read").contains("hrkv_max_helper_gets");
    if (j.at("read").is_object()) {
        if (!had_hrkv_policy) j["read"]["hrkv_policy"]="column_first";
        if (!had_hrkv_budget) j["read"]["hrkv_budget_ms"]=std::uint32_t(2000);
        if (!had_hrkv_gets) j["read"]["hrkv_max_helper_gets"]=std::uint32_t(64);
    }
    if (!had_encoding) j["encoding"]={{"cycle_budget_ms",std::uint32_t(5000)},{"drain_budget_ms",std::uint32_t(30000)},{"max_stripes_per_cycle",std::uint32_t(1)}};
    if (!had_grouping) j["grouping"] = {{"enabled",false},{"value_bytes",std::uint32_t(256)},{"seal_policy","full_only"}};
    fields(j, "config", {"config_version", "phase", "dataset_id", "proxy", "ring", "nodes",
        "memcached", "mysql", "objects", "coding", "grouping", "encoding", "read", "replay", "experiment"});
    c.config_version = number(j.at("config_version"), "config_version", 1, 1);
    c.phase = text(j.at("phase"), "phase");
    same(c.phase, "foundation", "phase");
    const auto dataset = text(j.at("dataset_id"), "dataset_id", 32);
    try { c.dataset_id = parse_id128(dataset); }
    catch (const std::invalid_argument&) { invalid("dataset_id", "must be 32 lowercase hexadecimal digits"); }

    const auto& proxy = j.at("proxy");
    fields(proxy, "proxy", {"transport", "max_inflight", "request_timeout_ms", "max_line_bytes"});
    c.proxy.transport = text(proxy.at("transport"), "proxy.transport");
    same(c.proxy.transport, "stdio_jsonl", "proxy.transport");
    c.proxy.max_inflight = number(proxy.at("max_inflight"), "proxy.max_inflight", 1, 1);
    c.proxy.request_timeout_ms = number(proxy.at("request_timeout_ms"), "proxy.request_timeout_ms");
    c.proxy.max_line_bytes = number(proxy.at("max_line_bytes"), "proxy.max_line_bytes", 1, 1048576);

    const auto& ring = j.at("ring");
    fields(ring, "ring", {"algorithm", "epoch", "seed", "virtual_nodes_per_node"});
    c.ring.algorithm = text(ring.at("algorithm"), "ring.algorithm");
    same(c.ring.algorithm, "sha256-u64be-v1", "ring.algorithm");
    c.ring.epoch = number(ring.at("epoch"), "ring.epoch", 1, UINT64_MAX);
    c.ring.seed = number(ring.at("seed"), "ring.seed", 0, UINT64_MAX);
    c.ring.virtual_nodes_per_node = number(ring.at("virtual_nodes_per_node"), "ring.virtual_nodes_per_node", 1, 65536);

    const auto& nodes = j.at("nodes");
    require(nodes.is_array() && !nodes.empty() && nodes.size() <= 4096,
            "nodes", "must be a nonempty array with at most 4096 nodes");
    std::set<NodeId> ids;
    std::set<std::pair<std::string, std::uint16_t>> endpoints;
    std::uint64_t active = 0;
    for (std::size_t i = 0; i < nodes.size(); ++i) {
        const auto& n = nodes.at(i);
        const auto path = "nodes[" + std::to_string(i) + "]";
        fields(n, path, {"id", "role", "host", "memcached_port"});
        NodeConfig node;
        node.id = number(n.at("id"), path + ".id", 0);
        auto role = text(n.at("role"), path + ".role");
        require(role == "active" || role == "spare", path + ".role", "must be active or spare");
        node.role = role == "active" ? NodeRole::Active : NodeRole::Spare;
        node.host = host(n.at("host"), path + ".host");
        node.memcached_port = number(n.at("memcached_port"), path + ".memcached_port", 1, 65535);
        require(ids.insert(node.id).second, path + ".id", "duplicate node id");
        require(endpoints.emplace(node.host, node.memcached_port).second, path, "duplicate endpoint");
        if (node.role == NodeRole::Active) ++active;
        c.nodes.push_back(std::move(node));
    }
    require(active > 0, "nodes", "at least one active node is required");
    require(active * c.ring.virtual_nodes_per_node <= 1048576, "ring", "token count exceeds 1048576");
    std::sort(c.nodes.begin(), c.nodes.end(), [](const auto& a, const auto& b) { return a.id < b.id; });

    const auto& mem = j.at("memcached");
    fields(mem, "memcached", {"protocol", "memory_mib_per_node", "max_item_bytes", "ttl_seconds",
        "connect_timeout_ms", "operation_timeout_ms", "noreply"});
    c.memcached.protocol = text(mem.at("protocol"), "memcached.protocol");
    same(c.memcached.protocol, "basic_text", "memcached.protocol");
    c.memcached.memory_mib_per_node = number(mem.at("memory_mib_per_node"), "memcached.memory_mib_per_node");
    c.memcached.max_item_bytes = number(mem.at("max_item_bytes"), "memcached.max_item_bytes");
    c.memcached.ttl_seconds = number(mem.at("ttl_seconds"), "memcached.ttl_seconds", 0, 0);
    c.memcached.connect_timeout_ms = number(mem.at("connect_timeout_ms"), "memcached.connect_timeout_ms");
    c.memcached.operation_timeout_ms = number(mem.at("operation_timeout_ms"), "memcached.operation_timeout_ms");
    c.memcached.noreply = boolean(mem.at("noreply"), "memcached.noreply");
    require(!c.memcached.noreply, "memcached.noreply", "write responses are required");
    require(c.memcached.max_item_bytes <= std::uint64_t(c.memcached.memory_mib_per_node) * 1048576,
            "memcached.max_item_bytes", "exceeds the instance memory budget");

    const auto& db = j.at("mysql");
    fields(db, "mysql", {"host", "port", "database", "username_env", "password_env",
        "connect_timeout_ms", "operation_timeout_ms"});
    c.mysql.host = host(db.at("host"), "mysql.host");
    c.mysql.port = number(db.at("port"), "mysql.port", 1, 65535);
    c.mysql.database = text(db.at("database"), "mysql.database", 64);
    require(identifier(c.mysql.database), "mysql.database", "must be an ASCII SQL identifier");
    c.mysql.username_env = text(db.at("username_env"), "mysql.username_env", 128);
    c.mysql.password_env = text(db.at("password_env"), "mysql.password_env", 128);
    require(identifier(c.mysql.username_env) && identifier(c.mysql.password_env),
            "mysql", "credential variable names must be ASCII identifiers");
    require(c.mysql.username_env != c.mysql.password_env, "mysql", "credential variable names must differ");
    c.mysql.connect_timeout_ms = number(db.at("connect_timeout_ms"), "mysql.connect_timeout_ms");
    c.mysql.operation_timeout_ms = number(db.at("operation_timeout_ms"), "mysql.operation_timeout_ms");

    const auto& obj = j.at("objects");
    fields(obj, "objects", {"max_table_bytes", "max_key_bytes", "max_value_bytes", "max_objects",
        "version_policy", "ack_policy"});
    c.objects.max_table_bytes = number(obj.at("max_table_bytes"), "objects.max_table_bytes", 1, 128);
    c.objects.max_key_bytes = number(obj.at("max_key_bytes"), "objects.max_key_bytes", 1, 1024);
    c.objects.max_value_bytes = number(obj.at("max_value_bytes"), "objects.max_value_bytes", 1, 5120);
    c.objects.max_objects = number(obj.at("max_objects"), "objects.max_objects", 1, UINT64_MAX);
    c.objects.version_policy = text(obj.at("version_policy"), "objects.version_policy");
    same(c.objects.version_policy, "immutable_versions", "objects.version_policy");
    c.objects.ack_policy = text(obj.at("ack_policy"), "objects.ack_policy");
    same(c.objects.ack_policy, "cache_ack_async_backup", "objects.ack_policy");

    const auto& code = j.at("coding");
    if (code.contains("layout"))
        fields(code, "coding", {"enabled", "k1", "m1", "k2", "m2", "chunk_bytes",
            "example_value_bytes", "example_objects_per_chunk", "parity_layout", "layout"});
    else
        fields(code, "coding", {"enabled", "k1", "m1", "k2", "m2", "chunk_bytes",
            "example_value_bytes", "example_objects_per_chunk", "parity_layout"});
    c.coding.enabled = boolean(code.at("enabled"), "coding.enabled");
#ifndef HRKV_HAVE_CODEC
    require(!c.coding.enabled,"coding.enabled","codec was disabled at build time");
#endif
    auto& coding = c.coding.parameters;
    const auto layout = code.value("layout", std::string("full_product_v1"));
    if (layout == "hierarchical_data_only_v1") coding.layout = CodingLayout::HierarchicalDataOnly;
    else require(layout == "full_product_v1", "coding.layout", "unknown coding layout");
    coding.k1 = number(code.at("k1"), "coding.k1", 1, 255);
    coding.m1 = number(code.at("m1"), "coding.m1", 1, 255);
    coding.k2 = number(code.at("k2"), "coding.k2", 1, 255);
    coding.m2 = number(code.at("m2"), "coding.m2", 1, 255);
    require(coding.k1 + coding.m1 <= 256 && coding.k2 + coding.m2 <= 256, "coding", "invalid GF(256) dimensions");
    coding.chunk_bytes = number(code.at("chunk_bytes"), "coding.chunk_bytes",1,max_chunk_bytes);
    c.coding.example_value_bytes = number(code.at("example_value_bytes"), "coding.example_value_bytes", 1, 5120);
    c.coding.example_objects_per_chunk = number(code.at("example_objects_per_chunk"), "coding.example_objects_per_chunk");
    c.coding.parity_layout = text(code.at("parity_layout"), "coding.parity_layout");
    same(c.coding.parity_layout, "whole_item_v1", "coding.parity_layout");
    require(std::uint64_t(c.coding.example_value_bytes) * c.coding.example_objects_per_chunk == coding.chunk_bytes,
            "coding", "fixed-size example does not match chunk capacity");
    require(c.objects.max_value_bytes <= coding.chunk_bytes, "objects.max_value_bytes", "exceeds chunk capacity");
    const auto& grouping = j.at("grouping");
    fields(grouping,"grouping",{"enabled","value_bytes","seal_policy"});
    c.grouping.enabled = boolean(grouping.at("enabled"),"grouping.enabled");
    c.grouping.value_bytes = number(grouping.at("value_bytes"),"grouping.value_bytes",1,5120);
    c.grouping.seal_policy = text(grouping.at("seal_policy"),"grouping.seal_policy");
    same(c.grouping.seal_policy,"full_only","grouping.seal_policy");
    if (c.grouping.enabled) {
        require(coding.chunk_bytes % c.grouping.value_bytes == 0,
                "grouping", "capacity must be divisible by fixed value_bytes");
        require(c.grouping.value_bytes <= c.objects.max_value_bytes,"grouping.value_bytes","exceeds object limit");
        require(coding.chunk_bytes/c.grouping.value_bytes<=max_chunk_members,"grouping","too many objects per block (maximum 262144)");
    }
    const auto& encoding=j.at("encoding");
    fields(encoding,"encoding",{"cycle_budget_ms","drain_budget_ms","max_stripes_per_cycle"});
    c.encoding.cycle_budget_ms=number(encoding.at("cycle_budget_ms"),"encoding.cycle_budget_ms",1,max_repair_budget_ms);
    c.encoding.drain_budget_ms=number(encoding.at("drain_budget_ms"),"encoding.drain_budget_ms",1,max_repair_budget_ms);
    c.encoding.max_stripes_per_cycle=number(encoding.at("max_stripes_per_cycle"),"encoding.max_stripes_per_cycle",1,64);
    if (c.coding.enabled) {
        require(c.grouping.enabled,"coding.enabled","requires fixed grouping");
        const auto grid=coding.block_count();
        require(grid<=4096 && grid*coding.chunk_bytes<=max_codec_grid_bytes,"coding","unsupported codec resource limits (grid maximum 1 GiB)");
        const auto member_count=coding.chunk_bytes/c.grouping.value_bytes;
        const auto packed_members=coding.chunk_bytes<=5120?member_count*256:((64*member_count+2)/3)*4;
        require((std::uint64_t(std::max(coding.k1,coding.k2))+1)*(packed_members+4096)+16384<=max_worker_frame_bytes,
                "coding","repair metadata exceeds worker frame budget");
        const auto active=std::count_if(c.nodes.begin(),c.nodes.end(),[](const auto& n){return n.role==NodeRole::Active;});
        require(static_cast<std::uint64_t>(active)>=grid,"nodes","coding requires distinct active nodes for all stripe blocks");
    }
    const auto key_bytes = object_item_key(c.dataset_id, Digest{}, UINT64_MAX).size();
    require(std::max<std::uint64_t>(c.objects.max_value_bytes, coding.chunk_bytes) + key_bytes + 256
            <= c.memcached.max_item_bytes, "memcached.max_item_bytes", "insufficient item size with metadata reserve");

    const auto& read = j.at("read");
    fields(read, "read", {"degraded_enabled", "mysql_fallback_enabled", "cache_refill_enabled",
                         "hrkv_policy", "hrkv_budget_ms", "hrkv_max_helper_gets"});
    c.read.degraded_enabled = boolean(read.at("degraded_enabled"), "read.degraded_enabled");
    c.read.hrkv_policy=text(read.at("hrkv_policy"),"read.hrkv_policy");
    require(c.read.hrkv_policy=="column_first" || c.read.hrkv_policy=="row_first"
        || c.read.hrkv_policy=="column_only" || c.read.hrkv_policy=="row_only","read.hrkv_policy","unknown hierarchical selection policy");
    c.read.hrkv_budget_ms=number(read.at("hrkv_budget_ms"),"read.hrkv_budget_ms",1,60000);
    c.read.hrkv_max_helper_gets=number(read.at("hrkv_max_helper_gets"),"read.hrkv_max_helper_gets",1,4096);
    if(c.read.degraded_enabled) {
        require(c.coding.enabled && c.grouping.enabled,"read.degraded_enabled","requires hierarchical coding and grouping");
        require(c.read.hrkv_budget_ms<=c.proxy.request_timeout_ms,"read.hrkv_budget_ms","exceeds request budget");
    }
    c.read.mysql_fallback_enabled = boolean(read.at("mysql_fallback_enabled"), "read.mysql_fallback_enabled");
    c.read.cache_refill_enabled = boolean(read.at("cache_refill_enabled"), "read.cache_refill_enabled");

    const auto& replay = j.at("replay");
    fields(replay, "replay", {"mode", "trace_format", "trace_path", "verify_bytes", "seed"});
    c.replay.mode = text(replay.at("mode"), "replay.mode");
    same(c.replay.mode, "sequential", "replay.mode");
    c.replay.trace_format = text(replay.at("trace_format"), "replay.trace_format");
    same(c.replay.trace_format, "hrkv-jsonl-v1", "replay.trace_format");
    if (!replay.at("trace_path").is_null()) {
        c.replay.trace_path = resolve_path(text(replay.at("trace_path"), "replay.trace_path"), c.project_root);
    }
    c.replay.verify_bytes = boolean(replay.at("verify_bytes"), "replay.verify_bytes");
    c.replay.seed = number(replay.at("seed"), "replay.seed", 0, UINT64_MAX);

    const auto& exp = j.at("experiment");
    fields(exp, "experiment", {"output_dir", "capture_memcached_stats", "save_sanitized_config"});
    c.experiment.output_dir = resolve_path(text(exp.at("output_dir"), "experiment.output_dir"), c.project_root);
    c.experiment.capture_memcached_stats = boolean(exp.at("capture_memcached_stats"), "experiment.capture_memcached_stats");
    c.experiment.save_sanitized_config = boolean(exp.at("save_sanitized_config"), "experiment.save_sanitized_config");

    const auto b64_size = [](std::uint64_t n) { return ((n + 2) / 3) * 4; };
    Json envelope = {{"format_version", 1}, {"op", "INSERT"}, {"dataset_id", dataset},
        {"request_id", std::string(32, '0')}, {"table_b64", ""}, {"key_b64", ""}, {"value_b64", ""}};
    const auto required_line_bytes = envelope.dump().size() + 1
        + b64_size(c.objects.max_table_bytes) + b64_size(c.objects.max_key_bytes) + b64_size(c.objects.max_value_bytes);
    require(c.proxy.max_line_bytes >= required_line_bytes, "proxy.max_line_bytes", "cannot fit maximum Base64 INSERT request");
    for (auto timeout : {c.memcached.connect_timeout_ms, c.memcached.operation_timeout_ms,
                         c.mysql.connect_timeout_ms, c.mysql.operation_timeout_ms}) {
        require(timeout <= c.proxy.request_timeout_ms, "proxy.request_timeout_ms", "is smaller than a backend timeout");
    }

    j["nodes"] = Json::array();
    for (const auto& node : c.nodes) {
        j["nodes"].push_back({{"id", node.id}, {"role", node.role == NodeRole::Active ? "active" : "spare"},
            {"host", node.host}, {"memcached_port", node.memcached_port}});
    }
    j["replay"]["trace_path"] = c.replay.trace_path ? Json(c.replay.trace_path->string()) : Json(nullptr);
    j["experiment"]["output_dir"] = c.experiment.output_dir.string();
    if (!had_grouping) j.erase("grouping");
    if (!had_encoding) j.erase("encoding");
    if (!had_hrkv_policy) j["read"].erase("hrkv_policy");
    if (!had_hrkv_budget) j["read"].erase("hrkv_budget_ms");
    if (!had_hrkv_gets) j["read"].erase("hrkv_max_helper_gets");
    c.sanitized_json = j.dump(-1, ' ', true);
    return c;
}

MysqlCredentials load_mysql_credentials(const MysqlConfig& config) {
    const auto get = [](const std::string& name) {
        const char* value = std::getenv(name.c_str());
        if (!value || !*value) throw ConfigError("required credential environment variable is missing or empty: " + name);
        return std::string(value);
    };
    return {get(config.username_env), get(config.password_env)};
}

std::string canonical_topology_json(const RingConfig& config, const std::vector<NodeConfig>& nodes) {
    auto sorted = nodes;
    std::sort(sorted.begin(), sorted.end(), [](const auto& a, const auto& b) { return a.id < b.id; });
    Json topology = {{"algorithm", config.algorithm}, {"epoch", config.epoch}, {"seed", config.seed},
        {"virtual_nodes_per_node", config.virtual_nodes_per_node}, {"nodes", Json::array()}};
    for (const auto& node : sorted) {
        topology["nodes"].push_back({{"id", node.id}, {"role", node.role == NodeRole::Active ? "active" : "spare"},
            {"host", node.host}, {"memcached_port", node.memcached_port}});
    }
    return topology.dump(-1, ' ', true);
}

}  // namespace hrkv
