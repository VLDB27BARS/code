// Native request coordinator. Database backup runs in an independent queue;
// foreground requests and redundancy protection never wait for SQL.
#include "hrkv/base64.hpp"
#include "hrkv/config.hpp"
#include "hrkv/hash.hpp"
#include "hrkv/hash_ring.hpp"
#include "hrkv/limits.hpp"
#include "hrkv/memcached_store.hpp"
#include "hrkv/hierarchical_codec.hpp"
#include "hrkv/persistence.hpp"

extern "C" {
#include <jerasure.h>
#include <reed_sol.h>
}

#include <nlohmann/json.hpp>
#include <algorithm>
#include <array>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <deque>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <limits>
#include <map>
#include <memory>
#include <mutex>
#include <netdb.h>
#include <optional>
#include <set>
#include <stdexcept>
#include <string>
#include <sys/socket.h>
#include <thread>
#include <unistd.h>
#include <vector>

using namespace hrkv;
using Json = nlohmann::json;
namespace {

constexpr std::size_t max_request_line = 65536;
constexpr std::size_t max_queue_tasks = 64;
constexpr std::uint32_t request_timeout_ms = 30000;

std::uint64_t elapsed_ns(std::chrono::steady_clock::time_point start) {
    return std::chrono::duration_cast<std::chrono::nanoseconds>(
        std::chrono::steady_clock::now() - start).count();
}
Deadline deadline() {
    return std::chrono::steady_clock::now() + std::chrono::milliseconds(request_timeout_ms);
}
std::string required_string(const Json& j, const char* name) {
    if (!j.contains(name) || !j.at(name).is_string()) throw std::invalid_argument(name);
    return j.at(name).get<std::string>();
}
std::uint64_t required_number(const Json& j, const char* name) {
    if (!j.contains(name) || !j.at(name).is_number_unsigned()) throw std::invalid_argument(name);
    return j.at(name).get<std::uint64_t>();
}
Digest parse_digest(const std::string& text) {
    const auto bytes = hex_decode(text);
    if (bytes.size() != Digest{}.size()) throw std::invalid_argument("digest size");
    Digest digest{};
    std::copy(bytes.begin(), bytes.end(), digest.begin());
    return digest;
}
Config cluster_config(const std::string& path, std::size_t value_bytes) {
    std::ifstream in(path);
    if (!in) throw std::runtime_error("cannot open cluster config");
    Json j; in >> j;
    Config c;
    // The common local configuration can be used directly by the request API.
    // The benchmark's compact cluster configuration remains supported.
    if (!j.contains("format")) {
        const auto absolute = std::filesystem::absolute(path);
        c = load_config(absolute, absolute.parent_path().parent_path());
        j["format"] = "hrkv-basic-request-cluster-v1";
        j["block_bytes"] = j.at("coding").at("chunk_bytes");
        j["memory_mib_per_instance"] = j.at("memcached").at("memory_mib_per_node");
        j["item_limit_bytes"] = j.at("memcached").at("max_item_bytes");
        const auto& coding = j.at("coding");
        if (coding.value("layout", std::string()) != "hierarchical_data_only_v1")
            throw std::invalid_argument("expected hierarchical redundancy");
        j["hrkv_configuration"] = Json::array({coding.at("k1"), coding.at("m1"),
                                                coding.at("k2"), coding.at("m2")});
    }
    if (required_string(j, "format") != "hrkv-basic-request-cluster-v1")
        throw std::invalid_argument("cluster format");
    if (c.project_root.empty()) {
        c.project_root = std::filesystem::absolute(j.value("project_root",
            std::filesystem::absolute(path).parent_path().string()));
        const auto db = j.value("mysql", Json::object());
        c.mysql.host = db.value("host", "127.0.0.1");
        c.mysql.port = db.value("port", 13306);
        c.mysql.database = db.value("database", "hrkv");
        c.mysql.username_env = db.value("username_env", "HRKV_MYSQL_USER");
        c.mysql.password_env = db.value("password_env", "HRKV_MYSQL_PASSWORD");
        c.mysql.connect_timeout_ms = db.value("connect_timeout_ms", 1000);
        c.mysql.operation_timeout_ms = db.value("operation_timeout_ms", 1500);
        c.read.mysql_fallback_enabled = true;
        c.read.cache_refill_enabled = true;
        c.read.degraded_enabled = true;
    }
    c.dataset_id = parse_id128(required_string(j, "dataset_id"));
    const auto& ring = j.at("ring");
    c.ring.algorithm = required_string(ring, "algorithm");
    c.ring.epoch = required_number(ring, "epoch");
    c.ring.seed = required_number(ring, "seed");
    c.ring.virtual_nodes_per_node = required_number(ring, "virtual_nodes_per_node");
    c.nodes.clear();
    for (const auto& n : j.at("nodes")) {
        NodeConfig node;
        node.id = required_number(n, "id");
        node.role = required_string(n, "role") == "active" ? NodeRole::Active : NodeRole::Spare;
        node.host = required_string(n, "host");
        const auto port = required_number(n, "memcached_port");
        if (port == 0 || port > 65535) throw std::invalid_argument("Memcached port");
        node.memcached_port = static_cast<std::uint16_t>(port);
        c.nodes.push_back(std::move(node));
    }
    std::sort(c.nodes.begin(), c.nodes.end(),
              [](const auto& a, const auto& b) { return a.id < b.id; });
    if (c.nodes.size() != 36 || value_bytes == 0 || value_bytes > 4096)
        throw std::invalid_argument("expected 36 nodes and 1..4096 byte values");
    std::set<std::uint16_t> ports;
    for (std::size_t i = 0; i < c.nodes.size(); ++i) {
        const auto& node = c.nodes[i];
        if (node.id != i || node.role != NodeRole::Active || node.host != "127.0.0.1"
            || !ports.insert(node.memcached_port).second)
            throw std::invalid_argument("expected local instances 0..35 with unique loopback ports");
    }
    const auto block_bytes = required_number(j, "block_bytes");
    if (block_bytes == 0 || block_bytes > max_chunk_bytes || block_bytes % value_bytes != 0)
        throw std::invalid_argument("block_bytes must be divisible by value_bytes and within the codec limit");
    if (j.contains("ec_configuration") &&
        j.at("ec_configuration") != Json::array({4, 2}))
        throw std::invalid_argument("RS must be pure RS(4,2)");
    if (j.contains("hrkv_configuration") &&
        j.at("hrkv_configuration") != Json::array({4, 2, 2, 2}))
        throw std::invalid_argument("HRKV must be (4,2,2,2)");
    c.memcached.protocol = "basic_text";
    c.memcached.memory_mib_per_node = required_number(j, "memory_mib_per_instance");
    c.memcached.max_item_bytes = required_number(j, "item_limit_bytes");
    c.memcached.connect_timeout_ms = 5000;
    c.memcached.operation_timeout_ms = request_timeout_ms;
    c.memcached.ttl_seconds = 0;
    c.memcached.noreply = false;
    c.coding.parameters = CodingParameters{4, 2, 2, 2, block_bytes,
                                       CodingLayout::HierarchicalDataOnly};
    c.objects.max_value_bytes = value_bytes;
    c.proxy.request_timeout_ms = request_timeout_ms;
    return c;
}
std::map<std::string, std::string> arguments(int argc, char** argv) {
    std::map<std::string, std::string> result;
    for (int i = 1; i < argc; i += 2) {
        if (i + 1 == argc || !result.emplace(argv[i], argv[i + 1]).second)
            throw std::invalid_argument("duplicate or missing argument");
    }
    const std::set<std::string> wanted{
        "--config", "--mode", "--host", "--port", "--value-bytes", "--output"};
    if (result.size() != wanted.size()) throw std::invalid_argument("missing argument");
    for (const auto& entry : result)
        if (!wanted.count(entry.first)) throw std::invalid_argument("unknown argument");
    return result;
}

struct Socket {
    int fd{-1};
    explicit Socket(int value = -1) : fd(value) {}
    ~Socket() { if (fd >= 0) ::close(fd); }
    Socket(const Socket&) = delete;
    Socket& operator=(const Socket&) = delete;
};
int listen_at(const std::string& host, const std::string& port) {
    addrinfo hints{};
    hints.ai_family = AF_INET;
    hints.ai_socktype = SOCK_STREAM;
    hints.ai_flags = AI_NUMERICHOST | AI_NUMERICSERV;
    addrinfo* addresses = nullptr;
    if (getaddrinfo(host.c_str(), port.c_str(), &hints, &addresses) != 0)
        throw std::runtime_error("invalid listen address");
    Socket socket;
    for (auto* a = addresses; a; a = a->ai_next) {
        socket.fd = ::socket(a->ai_family, a->ai_socktype, a->ai_protocol);
        if (socket.fd < 0) continue;
        int one = 1;
        setsockopt(socket.fd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one));
        if (::bind(socket.fd, a->ai_addr, a->ai_addrlen) == 0 &&
            ::listen(socket.fd, 8) == 0) break;
        ::close(socket.fd);
        socket.fd = -1;
    }
    freeaddrinfo(addresses);
    if (socket.fd < 0) throw std::runtime_error("cannot bind coordinator");
    const int result = socket.fd;
    socket.fd = -1;
    return result;
}
void send_all(int fd, const std::string& data) {
    std::size_t sent = 0;
    while (sent < data.size()) {
        const auto n = ::send(fd, data.data() + sent, data.size() - sent, MSG_NOSIGNAL);
        if (n <= 0) throw std::runtime_error("client send failed");
        sent += static_cast<std::size_t>(n);
    }
}
class Lines {
public:
    explicit Lines(int fd) : fd_(fd) {}
    bool next(std::string& line) {
        line.clear();
        for (;;) {
            if (begin_ == end_) {
                const auto n = ::recv(fd_, buffer_.data(), buffer_.size(), 0);
                if (n == 0) {
                    if (line.empty()) return false;
                    throw std::runtime_error("truncated request line");
                }
                if (n < 0) throw std::runtime_error("client receive failed");
                begin_ = 0;
                end_ = static_cast<std::size_t>(n);
            }
            const auto* start = buffer_.data() + begin_;
            const auto* stop = buffer_.data() + end_;
            const auto* found = std::find(start, stop, '\n');
            const auto count = static_cast<std::size_t>(found - start);
            if (line.size() + count > max_request_line) throw std::runtime_error("request too large");
            line.append(start, count);
            begin_ += count;
            if (found != stop) {
                ++begin_;
                return true;
            }
        }
    }
private:
    int fd_;
    std::array<char, 16384> buffer_{};
    std::size_t begin_{}, end_{};
};

struct Entry {
    NodeId node{};
    std::size_t length{};
    Digest value_digest{};
    Version version{1};
    bool deleted{false};
};
struct Task {
    NodeId primary{};
    Digest key_digest{};
    std::string key;
    Bytes value;
};
struct PendingRecord {
    NodeId primary{};
    Digest key_digest{};
    std::string key;
    std::size_t length{};
    Digest value_digest{};
};
struct Member {
    std::string key;
    Bytes value;
};
struct Block {
    NodeId node{};
    std::vector<Member> members;
};
struct Counters {
    std::uint64_t insert_ok{}, update_ok{}, delete_ok{}, read_ok{}, cache_get_commands{}, cache_set_commands{};
    std::uint64_t protection_processing_ns{}, protected_objects{};
    std::uint64_t parity_items{}, replica_items{}, metadata_items{}, filler_items{};
    std::uint64_t manifest_key_bytes{}, manifest_value_bytes{};
    std::uint64_t submitted_objects{}, groups{}, full_data_blocks{}, full_groups{};
};
struct Sample {
    NodeId node{};
    std::string key;
    Digest digest{};
};

class RawDeletes {
public:
    explicit RawDeletes(const Config& c) {
        for (const auto& n : c.nodes) nodes_.emplace(n.id, Node(n.host, n.memcached_port));
    }
    void add(NodeId id, const std::string& key) {
        auto& n = nodes_.at(id);
        if (key.find_first_of(" \r\n") != std::string::npos) throw std::runtime_error("bad cleanup key");
        n.commands += "delete " + key + "\r\n";
        ++n.pending;
        ++expected_;
        if (n.pending >= 64) flush(n);
    }
    std::pair<std::uint64_t, std::uint64_t> finish() {
        for (auto& entry : nodes_) flush(entry.second);
        return {expected_, deleted_};
    }
private:
    struct Node {
        std::string host;
        std::uint16_t port{};
        std::unique_ptr<Socket> socket;
        std::unique_ptr<Lines> lines;
        std::string commands;
        std::size_t pending{};
        Node(std::string address, std::uint16_t number)
            : host(std::move(address)), port(number) {}
    };
    std::map<NodeId, Node> nodes_;
    std::uint64_t expected_{}, deleted_{};
    static void connect_node(Node& n) {
        addrinfo hints{}; hints.ai_family = AF_UNSPEC; hints.ai_socktype = SOCK_STREAM;
        addrinfo* addresses = nullptr;
        if (getaddrinfo(n.host.c_str(), std::to_string(n.port).c_str(),
                        &hints, &addresses) != 0) throw std::runtime_error("cleanup DNS failed");
        for (auto* a = addresses; a; a = a->ai_next) {
            auto socket = std::make_unique<Socket>(::socket(a->ai_family, a->ai_socktype, a->ai_protocol));
            if (socket->fd < 0) continue;
            if (::connect(socket->fd, a->ai_addr, a->ai_addrlen) == 0) {
                n.socket = std::move(socket);
                break;
            }
        }
        freeaddrinfo(addresses);
        if (!n.socket) throw std::runtime_error("cleanup connect failed");
        n.lines = std::make_unique<Lines>(n.socket->fd);
        timeval timeout{30, 0};
        setsockopt(n.socket->fd, SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof(timeout));
        setsockopt(n.socket->fd, SOL_SOCKET, SO_SNDTIMEO, &timeout, sizeof(timeout));
    }
    void flush(Node& n) {
        if (!n.pending) return;
        if (!n.socket) connect_node(n);
        send_all(n.socket->fd, n.commands);
        std::string line;
        for (std::size_t i = 0; i < n.pending; ++i) {
            if (!n.lines->next(line)) throw std::runtime_error("cleanup reply failed");
            if (line == "DELETED\r") ++deleted_;
            else if (line != "NOT_FOUND\r")
                throw std::runtime_error("cleanup rejected: " + line);
        }
        n.commands.clear();
        n.pending = 0;
    }
};

class Coordinator {
public:
    Coordinator(Config config, std::string mode, std::size_t value_bytes)
        : config_(std::move(config)), mode_(std::move(mode)), value_bytes_(value_bytes),
          ring_(config_.ring, config_.nodes), foreground_(config_), background_(config_),
          persistence_(config_, "basic-" + mode_) {
        if (mode_ != "Ideal" && mode_ != "Rep3" && mode_ != "RS" && mode_ != "HRKV")
            throw std::invalid_argument("invalid mode");
        if (mode_ == "RS") {
            std::unique_ptr<int, decltype(&std::free)> matrix(
                reed_sol_vandermonde_coding_matrix(4, 2, 8), &std::free);
            if (!matrix) throw std::runtime_error("RS matrix unavailable");
            for (std::size_t i = 0; i < rs_matrix_.size(); ++i)
                rs_matrix_[i] = matrix.get()[i];
            Bytes identity{'r','s','4','2','-','g','f','8',0};
            for (auto value : rs_matrix_) identity.push_back(static_cast<std::uint8_t>(value));
            profile_ = hex_encode(sha256(identity));
        } else if (mode_ == "HRKV") {
            profile_ = hex_encode(codec_.profile(config_.coding.parameters).digest);
        }
        load_metadata();
        if (mode_ != "Ideal") worker_ = std::thread([this] { work(); });
    }
    ~Coordinator() {
        {
            std::lock_guard<std::mutex> lock(mutex_);
            stopping_ = true;
            condition_.notify_all();
        }
        if (worker_.joinable()) worker_.join();
    }
    const Json& handle(const Json& request) {
        const auto started = std::chrono::steady_clock::now();
        if (!request.is_object()) throw std::invalid_argument("request must be object");
        const auto op = required_string(request, "op");
        if (op == "STATS") {
            response_ = stats();
            object_response_ready_ = false;
            return response_;
        }
        if (op == "DRAIN") {
            response_ = drain();
            object_response_ready_ = false;
            return response_;
        }
        if (op == "VERIFY") {
            response_ = verify();
            object_response_ready_ = false;
            return response_;
        }
        if (op == "CLEANUP") {
            response_ = cleanup();
            object_response_ready_ = false;
            return response_;
        }
        if (op == "STOP") {
            stopping_service_ = true;
            response_ = Json{{"status", "OK"}, {"op", "STOP"}};
            object_response_ready_ = false;
            return response_;
        }
        if (!object_response_ready_) {
            response_ = Json{{"format_version", 1}, {"dataset_id", hex_encode(config_.dataset_id)},
                             {"request_id", nullptr}, {"op", op}, {"status", "INVALID_ARGUMENT"},
                             {"node_id", nullptr}, {"object_version", nullptr}, {"durable", false},
                             {"cache_written", false}, {"encoded", false}, {"replayed", false},
                             {"source", "NONE"}, {"value_b64", nullptr}, {"cache_refilled", false}};
            object_response_ready_ = true;
        } else {
            // The server handles one request at a time. Restore every mutable field
            // before processing the next object request, including error responses.
            response_["request_id"] = nullptr;
            response_["op"] = op;
            response_["status"] = "INVALID_ARGUMENT";
            response_["node_id"] = nullptr;
            response_["object_version"] = nullptr;
            response_["cache_written"] = false;
            response_["cache_refilled"] = false;
            response_["source"] = "NONE";
            response_["value_b64"] = nullptr;
        }
        Json& response = response_;
        try {
            if (op != "INSERT" && op != "READ" && op != "UPDATE" && op != "DELETE")
                throw std::invalid_argument("operation");
            if (required_number(request, "format_version") != 1 ||
                parse_id128(required_string(request, "dataset_id")) != config_.dataset_id)
                throw std::invalid_argument("contract");
            response["request_id"] = hex_encode(parse_id128(required_string(request, "request_id")));
            const auto table = base64_decode(required_string(request, "table_b64"));
            const auto key_bytes = base64_decode(required_string(request, "key_b64"));
            if (table.empty() || table.size() > 128 || key_bytes.empty() || key_bytes.size() > 1024)
                throw std::invalid_argument("identity size");
            const auto digest = object_key_digest(table, key_bytes);
            const auto current = directory_.find(digest);
            const bool visible = current != directory_.end() && !current->second.deleted;
            if (op == "INSERT" || op == "UPDATE") {
                auto value = base64_decode(required_string(request, "value_b64"));
                if (value.size() != value_bytes_)
                    throw std::invalid_argument("value size");
                if (op == "INSERT" && visible) {
                    response["status"] = "ALREADY_EXISTS";
                } else if (op == "UPDATE" && !visible) {
                    response["status"] = "NOT_FOUND";
                } else {
                    auto previous_version = current == directory_.end() ? Version{0} : current->second.version;
                    const auto after_versions = retained_versions_.upper_bound(
                        {digest, std::numeric_limits<Version>::max()});
                    if (after_versions != retained_versions_.begin()) {
                        const auto previous = std::prev(after_versions);
                        if (previous->first.first == digest)
                            previous_version = std::max(previous_version, previous->first.second);
                    }
                    if (previous_version == std::numeric_limits<Version>::max())
                        throw std::invalid_argument("object version exhausted");
                    const auto version = previous_version + 1;
                    const auto internal = object_item_key(config_.dataset_id, digest, version);
                    const auto node = current == directory_.end() ? ring_.owner(digest) : current->second.node;
                    {
                        std::lock_guard<std::mutex> lock(mutex_);
                        ++counters_.cache_set_commands;
                    }
                    const auto result = foreground_.set(node, internal, value, deadline());
                    if (result != CacheResult::Stored) {
                        response["status"] = "BACKEND_UNAVAILABLE";
                    } else {
                        // Retain every stored version: existing parity and pending
                        // protection tasks continue referring to their original keys.
                        retained_versions_[{digest, version}] = node;
                        const auto updated = Entry{node, value.size(), sha256(value), version, false};
                        const Json metadata{{"table_b64", base64_encode(table)},
                            {"key_b64", base64_encode(key_bytes)}, {"node_id", node},
                            {"value_length_bytes", value.size()},
                            {"value_digest", hex_encode(updated.value_digest)},
                            {"version", version}, {"deleted", false}};
                        persist_metadata(Json{{"kind", "object"},
                            {"dataset", hex_encode(config_.dataset_id)},
                            {"key", hex_encode(digest)}, {"version", version},
                            {"metadata", metadata}, {"value_b64", base64_encode(value)}});
                        if (mode_ != "Ideal") {
                            try { enqueue(Task{node, digest, internal, std::move(value)}); }
                            catch (const std::exception&) {
                                response["status"] = "BACKEND_UNAVAILABLE";
                            }
                        }
                        if (response["status"] != "BACKEND_UNAVAILABLE") {
                            directory_[digest] = updated;
                            persist_metadata(Json{{"kind", "head"},
                                {"dataset", hex_encode(config_.dataset_id)},
                                {"key", hex_encode(digest)}, {"version", version},
                                {"metadata", metadata}});
                            cleanup_result_.reset();
                            response["status"] = "OK";
                            response["cache_written"] = true;
                            response["node_id"] = node;
                            response["object_version"] = version;
                            if (op == "INSERT") ++counters_.insert_ok;
                            else ++counters_.update_ok;
                        }
                    }
                }
            } else if (op == "DELETE") {
                if (!visible) {
                    response["status"] = "NOT_FOUND";
                } else {
                    // Removing visibility does not remove bytes needed by any
                    // already generated parity or queued protection operation.
                    current->second.deleted = true;
                    persist_metadata(Json{{"kind", "head"},
                        {"dataset", hex_encode(config_.dataset_id)},
                        {"key", hex_encode(digest)}, {"version", current->second.version},
                        {"metadata", {{"node_id", current->second.node},
                            {"value_length_bytes", current->second.length},
                            {"value_digest", hex_encode(current->second.value_digest)},
                            {"version", current->second.version}, {"deleted", true}}}});
                    cleanup_result_.reset();
                    response["status"] = "OK";
                    response["node_id"] = current->second.node;
                    response["object_version"] = current->second.version;
                    ++counters_.delete_ok;
                }
            } else {
                if (!visible) {
                    response["status"] = "NOT_FOUND";
                } else {
                    const auto& entry = current->second;
                    const auto internal = object_item_key(config_.dataset_id, digest, entry.version);
                    ++counters_.cache_get_commands;
                    auto result = foreground_.get(entry.node, internal, deadline());
                    std::string source = "CACHE";
                    if (result.result != CacheResult::Hit || result.value.size() != entry.length ||
                        sha256(result.value) != entry.value_digest) {
                        result = recover(digest, entry, internal);
                        source = "DEGRADED";
                        if (result.result != CacheResult::Hit && config_.read.mysql_fallback_enabled) {
                            ObjectIndex index;
                            index.identity = ObjectIdentity{config_.dataset_id, table, key_bytes};
                            index.key_digest = digest;
                            index.object_version = entry.version;
                            index.value_digest = entry.value_digest;
                            index.value_length_bytes = entry.length;
                            result = persistence_.fetch_value(index, deadline());
                            source = "MYSQL";
                        }
                        if (result.result == CacheResult::Hit && config_.read.cache_refill_enabled)
                            response["cache_refilled"] =
                                foreground_.set(entry.node, internal, result.value, deadline()) == CacheResult::Stored;
                    }
                    if (result.result == CacheResult::Hit &&
                        result.value.size() == entry.length &&
                        sha256(result.value) == entry.value_digest) {
                        response["status"] = "OK";
                        response["source"] = source;
                        response["value_b64"] = base64_encode(result.value);
                        response["node_id"] = entry.node;
                        response["object_version"] = entry.version;
                        ++counters_.read_ok;
                    } else {
                        response["status"] = result.result == CacheResult::Hit
                            ? "INTEGRITY_ERROR" : "BACKEND_UNAVAILABLE";
                    }
                }
            }
        } catch (const std::invalid_argument&) {
            response["status"] = "INVALID_ARGUMENT";
        } catch (const Json::exception&) {
            response["status"] = "INVALID_ARGUMENT";
        } catch (const std::exception&) {
            response["status"] = "BACKEND_UNAVAILABLE";
        }
        response["elapsed_us"] = elapsed_ns(started) / 1000;
        return response;
    }
    bool stopping_service() const { return stopping_service_; }
    Json stats() const {
        std::lock_guard<std::mutex> lock(mutex_);
        return stats_locked();
    }
    Json drain() {
        const auto started = std::chrono::steady_clock::now();
        if (mode_ != "Ideal") {
            std::unique_lock<std::mutex> lock(mutex_);
            if (error_.empty()) {
                drain_requested_ = true;
                drain_done_ = false;
                condition_.notify_all();
                condition_.wait(lock, [&] { return drain_done_ || !error_.empty(); });
            }
        }
        auto result = stats();
        // Count stored metadata fields, excluding container and allocator overhead.
        // All modes retain a current entry/tombstone and keys for stored versions.
        constexpr std::uint64_t directory_entry_field_bytes =
            2 * sizeof(Digest) + sizeof(NodeId) + sizeof(std::size_t) + sizeof(Version) + sizeof(bool);
        constexpr std::uint64_t retained_version_field_bytes = sizeof(Digest) + sizeof(Version) + sizeof(NodeId);
        const auto directory_field_bytes =
            static_cast<std::uint64_t>(directory_.size()) * directory_entry_field_bytes +
            static_cast<std::uint64_t>(retained_versions_.size()) * retained_version_field_bytes;
        result["directory_entries"] = directory_.size();
        result["retained_versions"] = retained_versions_.size();
        result["directory_field_bytes"] = directory_field_bytes;
        result["manifest_key_bytes"] = counters_.manifest_key_bytes;
        result["manifest_value_bytes"] = counters_.manifest_value_bytes;
        result["metadata_record_bytes"] = directory_field_bytes +
            counters_.manifest_key_bytes + counters_.manifest_value_bytes;
        result["op"] = "DRAIN";
        result["elapsed_us"] = elapsed_ns(started) / 1000;
        if (result["pending_tasks"] != 0) result["status"] = "BACKEND_UNAVAILABLE";
        return result;
    }
    Json cleanup() {
        auto result = drain();
        if (cleanup_result_) return *cleanup_result_;
        RawDeletes cleaner(config_);
        for (const auto& item : retained_versions_) {
            const auto& digest = item.first.first;
            const auto key = object_item_key(config_.dataset_id, digest, item.first.second);
            cleaner.add(item.second, key);
            if (mode_ == "Rep3")
                for (auto node : replicas(item.second, digest)) cleaner.add(node, key);
        }
        for (const auto& item : owned_) cleaner.add(item.first, item.second);
        const auto [expected, deleted] = cleaner.finish();
        cleanup_result_ = Json{{"op", "CLEANUP"},
            {"status", result["status"] == "OK" && expected == deleted
                ? "OK" : "INTEGRITY_ERROR"},
            {"expected", expected}, {"deleted", deleted}};
        if (cleanup_result_->at("status") == "OK") {
            directory_.clear();
            retained_versions_.clear();
            owned_.clear();
            samples_.clear();
            active_.clear();
            sealed_.clear();
            {
                std::lock_guard<std::mutex> lock(metadata_mutex_);
                manifests_.clear();
                protected_keys_.clear();
            }
            {
                std::lock_guard<std::mutex> lock(journal_mutex_);
                std::filesystem::create_directories(metadata_path().parent_path());
                std::ofstream empty(metadata_path(), std::ios::binary | std::ios::trunc);
                if (!empty) throw std::runtime_error("cannot clear local benchmark metadata");
            }
        }
        return *cleanup_result_;
    }
    Json verify() {
        auto state = drain();
        if (state.at("status") != "OK") return state;
        std::uint64_t verified = 0;
        for (const auto& sample : samples_) {
            ++counters_.cache_get_commands;
            const auto item = foreground_.get(sample.node, sample.key, deadline());
            if (item.result != CacheResult::Hit || sha256(item.value) != sample.digest)
                return Json{{"op", "VERIFY"}, {"status", "INTEGRITY_ERROR"},
                    {"verified", verified}, {"sample_count", samples_.size()}};
            ++verified;
        }
        return Json{{"op", "VERIFY"}, {"status", "OK"},
            {"verified", verified}, {"sample_count", samples_.size()}};
    }
private:
    Config config_;
    std::string mode_;
    std::size_t value_bytes_;
    ConsistentHashRing ring_;
    MemcachedStore foreground_;
    MemcachedStore background_;
    AsyncPersistence persistence_;
    JerasureCodec codec_;
    std::array<int, 8> rs_matrix_{};
    std::string profile_;
    Json response_;
    bool object_response_ready_{};
    std::map<Digest, Entry> directory_;
    std::map<std::pair<Digest, Version>, NodeId> retained_versions_;
    std::vector<std::pair<NodeId, std::string>> owned_;
    std::vector<Sample> samples_;
    std::map<NodeId, std::vector<Member>> active_;
    std::map<NodeId, std::deque<Block>> sealed_;
    std::map<std::uint64_t, Json> manifests_;
    std::map<std::string, std::pair<std::uint64_t, std::size_t>> protected_keys_;
    std::mutex metadata_mutex_;
    std::mutex journal_mutex_;
    std::uint64_t group_sequence_{};
    mutable std::mutex mutex_;
    std::condition_variable condition_;
    std::deque<Task> queue_;
    std::deque<PendingRecord> restored_tasks_;
    std::thread worker_;
    Counters counters_;
    std::string error_;
    bool stopping_{}, stopping_service_{}, drain_requested_{}, drain_done_{}, busy_{};
    std::optional<Json> cleanup_result_;

    std::filesystem::path metadata_path() const {
        return config_.project_root / "runtime" / "basic" /
            hex_encode(config_.dataset_id) / mode_ / "metadata.jsonl";
    }
    void index_manifest(const Json& manifest) {
        const auto sequence = manifest.at("sequence").get<std::uint64_t>();
        manifests_[sequence] = manifest;
        group_sequence_ = std::max(group_sequence_, sequence);
        for (const auto& block : manifest.at("data_blocks")) {
            std::size_t offset = 0;
            for (const auto& key : block.at("object_keys")) {
                protected_keys_[key.get<std::string>()] = {sequence, offset};
                offset += manifest.at("value_bytes").get<std::size_t>();
            }
        }
    }
    void load_metadata() {
        const auto path = metadata_path();
        if (!std::filesystem::exists(path)) return;
        std::ifstream stream(path);
        std::string line;
        std::map<std::string, PendingRecord> retained;
        std::uint64_t complete_end = 0;
        while (std::getline(stream, line)) {
            if (stream.eof()) break;
            const auto event = Json::parse(line);
            if (event.at("dataset") != hex_encode(config_.dataset_id))
                throw std::runtime_error("local metadata dataset mismatch");
            const auto kind = event.at("kind").get<std::string>();
            const auto& metadata = event.at("metadata");
            if (kind == "object") {
                const auto digest = parse_digest(event.at("key").get<std::string>());
                const auto version = event.at("version").get<Version>();
                const auto node = metadata.at("node_id").get<NodeId>();
                const auto internal = object_item_key(config_.dataset_id, digest, version);
                retained_versions_[{digest, version}] = node;
                retained[internal] = PendingRecord{node, digest, internal,
                    metadata.at("value_length_bytes"),
                    parse_digest(metadata.at("value_digest").get<std::string>())};
            } else if (kind == "head") {
                directory_[parse_digest(event.at("key").get<std::string>())] = Entry{
                    metadata.at("node_id"), metadata.at("value_length_bytes"),
                    parse_digest(metadata.at("value_digest").get<std::string>()),
                    metadata.at("version"), metadata.at("deleted")};
            } else if (kind == "stripe") {
                if (metadata.at("system") != mode_ ||
                    metadata.at("block_bytes").get<std::uint64_t>() != config_.coding.parameters.chunk_bytes ||
                    metadata.at("value_bytes").get<std::size_t>() != value_bytes_ ||
                    metadata.at("codec_profile") != profile_)
                    throw std::runtime_error("local protection metadata configuration mismatch");
                index_manifest(metadata);
            }
            complete_end += static_cast<std::uint64_t>(line.size()) + 1;
        }
        stream.close();
        if (complete_end < std::filesystem::file_size(path))
            std::filesystem::resize_file(path, complete_end);
        for (const auto& item : manifests_) {
            const auto& manifest = item.second;
            std::set<NodeId> used;
            for (const auto& block : manifest.at("data_blocks")) {
                const auto node = block.at("node_id").get<NodeId>();
                used.insert(node);
                const auto real = block.at("real_objects").get<std::size_t>();
                counters_.protected_objects += real;
                if (real == config_.coding.parameters.chunk_bytes / value_bytes_)
                    ++counters_.full_data_blocks;
                if (real == 0) {
                    owned_.emplace_back(node, block.at("object_keys").at(0).get<std::string>());
                    ++counters_.filler_items;
                }
            }
            std::vector<NodeId> available;
            for (const auto& node : config_.nodes) if (!used.count(node.id)) available.push_back(node.id);
            std::rotate(available.begin(), available.begin() + (item.first - 1) % available.size(), available.end());
            for (const auto& block : manifest.at("parity_blocks")) {
                owned_.emplace_back(block.at("node_id").get<NodeId>(), block.at("key").get<std::string>());
                ++counters_.parity_items;
            }
            const auto metadata_key = "hrkvbench:m:" + hex_encode(config_.dataset_id) + ":" + std::to_string(item.first);
            const auto metadata_node = available.at(manifest.at("parity_blocks").size());
            owned_.emplace_back(metadata_node, metadata_key);
            ++counters_.groups;
            ++counters_.metadata_items;
            counters_.manifest_key_bytes += metadata_key.size();
            counters_.manifest_value_bytes += manifest.dump().size();
        }
        if (mode_ != "Ideal") {
            counters_.submitted_objects = retained.size();
            for (const auto& item : retained)
                if (mode_ == "Rep3" || !protected_keys_.count(item.first)) restored_tasks_.push_back(item.second);
        }
    }
    void persist_metadata(const Json& event) {
        // This journal contains metadata only. Failed bytes are never used as
        // helper input; queued payloads are accessible only to the backup worker.
        auto local = event;
        local.erase("value_b64");
        {
            std::lock_guard<std::mutex> lock(journal_mutex_);
            std::filesystem::create_directories(metadata_path().parent_path());
            std::ofstream stream(metadata_path(), std::ios::app | std::ios::binary);
            stream << local.dump() << '\n';
            stream.flush();
            if (!stream) throw std::runtime_error("local metadata write failed");
        }
        persistence_.enqueue(event);
    }

    CacheRead recover(const Digest& digest, const Entry& entry, const std::string& internal) {
        if (mode_ == "Rep3") {
            for (const auto node : replicas(entry.node, digest)) {
                auto value = foreground_.get(node, internal, deadline());
                if (value.result == CacheResult::Hit && value.value.size() == entry.length &&
                    sha256(value.value) == entry.value_digest) return value;
            }
        }
        if (mode_ != "RS" && mode_ != "HRKV") return CacheRead{CacheResult::Miss, {}, 0};
        Json manifest;
        std::size_t offset{};
        {
            std::lock_guard<std::mutex> lock(metadata_mutex_);
            const auto found = protected_keys_.find(internal);
            if (found == protected_keys_.end()) return CacheRead{CacheResult::Miss, {}, 0};
            manifest = manifests_.at(found->second.first);
            offset = found->second.second;
        }
        BlockCoordinate target{};
        bool found_target = false;
        for (const auto& block : manifest.at("data_blocks"))
            for (const auto& key : block.at("object_keys")) if (key == internal) {
                target = BlockCoordinate{block.at("row"), block.at("column")};
                found_target = true;
            }
        if (!found_target) return CacheRead{CacheResult::Miss, {}, 0};
        const auto retrieve = [&](const Json& block, bool parity) -> std::optional<Bytes> {
            const auto node = block.at("node_id").get<NodeId>();
            if (parity) {
                auto read = foreground_.get(node, block.at("key"), deadline());
                if (read.result != CacheResult::Hit || read.value.size() != config_.coding.parameters.chunk_bytes ||
                    hex_encode(sha256(read.value)) != block.at("sha256")) return {};
                return Bytes(read.value.begin() + offset, read.value.begin() + offset + entry.length);
            }
            const auto real_objects = block.at("real_objects").get<std::size_t>();
            if (offset / value_bytes_ >= real_objects) return Bytes(entry.length, 0);
            const auto& key = block.at("object_keys").at(offset / value_bytes_);
            auto read = foreground_.get(node, key.get<std::string>(), deadline());
            if (read.result != CacheResult::Hit || read.value.size() != entry.length) return {};
            return std::move(read.value);
        };
        auto parameters = config_.coding.parameters;
        if (mode_ == "RS") { parameters.k2 = 1; parameters.m2 = 1; }
        const auto try_axis = [&](RepairAxis axis) -> std::optional<Bytes> {
            const auto required = axis == RepairAxis::Row ? parameters.k1 : parameters.k2;
            std::vector<HelperSlice> helpers;
            for (const auto* name : {"data_blocks", "parity_blocks"}) {
                for (const auto& block : manifest.at(name)) {
                    const BlockCoordinate coordinate{block.at("row"), block.at("column")};
                    if (coordinate.row == target.row && coordinate.column == target.column) continue;
                    if ((axis == RepairAxis::Row && coordinate.row != target.row) ||
                        (axis == RepairAxis::Column && coordinate.column != target.column)) continue;
                    if (auto value = retrieve(block, std::string(name) == "parity_blocks"))
                        helpers.push_back(HelperSlice{coordinate, 1, offset, std::move(*value)});
                    if (helpers.size() == required) break;
                }
                if (helpers.size() == required) break;
            }
            if (helpers.size() != required) return {};
            try {
                auto value = codec_.decode_interval(parameters, 1, axis, target,
                    offset, entry.length, helpers);
                if (sha256(value) == entry.value_digest) return value;
            } catch (const std::exception&) {}
            return {};
        };
        if (mode_ == "HRKV")
            if (auto value = try_axis(RepairAxis::Column))
                return CacheRead{CacheResult::Hit, *value, value->size()};
        if (auto value = try_axis(RepairAxis::Row))
            return CacheRead{CacheResult::Hit, *value, value->size()};
        return CacheRead{CacheResult::Miss, {}, 0};
    }

    Json stats_locked() const {
        const auto pending = counters_.submitted_objects - counters_.protected_objects;
        return Json{{"status", error_.empty() ? "OK" : "BACKEND_UNAVAILABLE"},
            {"mode", mode_}, {"codec_profile", profile_.empty() ? Json(nullptr) : Json(profile_)},
            {"insert_ok", counters_.insert_ok}, {"update_ok", counters_.update_ok},
            {"delete_ok", counters_.delete_ok}, {"read_ok", counters_.read_ok},
            {"cache_get_commands", counters_.cache_get_commands},
            {"cache_set_commands", counters_.cache_set_commands},
            {"protection_processing_ns", counters_.protection_processing_ns},
            {"protected_objects", counters_.protected_objects},
            {"parity_items", counters_.parity_items}, {"replica_items", counters_.replica_items},
            {"metadata_items", counters_.metadata_items}, {"filler_items", counters_.filler_items},
            {"groups", counters_.groups}, {"full_data_blocks", counters_.full_data_blocks},
            {"full_groups", counters_.full_groups}, {"pending_tasks", pending},
            {"background_error", error_.empty() ? Json(nullptr) : Json(error_)}};
    }
    void enqueue(Task task) {
        std::unique_lock<std::mutex> lock(mutex_);
        condition_.wait(lock, [&] { return queue_.size() < max_queue_tasks || !error_.empty(); });
        if (!error_.empty()) throw std::runtime_error(error_);
        queue_.push_back(std::move(task));
        ++counters_.submitted_objects;
        condition_.notify_all();
    }
    std::vector<NodeId> replicas(NodeId primary, const Digest& digest) const {
        std::vector<std::pair<Digest, NodeId>> candidates;
        bool found_primary = false;
        for (const auto& node : config_.nodes) {
            if (node.id == primary) { found_primary = true; continue; }
            Bytes framed(digest.begin(), digest.end());
            for (int shift = 24; shift >= 0; shift -= 8)
                framed.push_back(static_cast<std::uint8_t>(node.id >> shift));
            candidates.emplace_back(sha256(framed), node.id);
        }
        if (!found_primary || candidates.size() < 2) throw std::runtime_error("replica topology");
        std::sort(candidates.begin(), candidates.end());
        // A single host uses distinct logical instances for all three copies.
        std::vector<NodeId> result{candidates[0].second, candidates[1].second};
        return result;
    }
    void set_background(NodeId node, const std::string& key, const Bytes& value) {
        {
            std::lock_guard<std::mutex> lock(mutex_);
            ++counters_.cache_set_commands;
        }
        if (background_.set(node, key, value, deadline()) != CacheResult::Stored)
            throw std::runtime_error("background SET failed");
    }
    void remember_sample(NodeId node, const std::string& key, const Bytes& value) {
        if (samples_.size() == 32) samples_.erase(samples_.begin());
        samples_.push_back(Sample{node, key, sha256(value)});
    }
    void work() {
        try {
            for (;;) {
                Task task;
                bool have_task = false, do_drain = false;
                {
                    std::unique_lock<std::mutex> lock(mutex_);
                    condition_.wait(lock, [&] {
                        return stopping_ || !restored_tasks_.empty() || !queue_.empty() || drain_requested_;
                    });
                    if (stopping_ && queue_.empty() && restored_tasks_.empty()) return;
                    if (!restored_tasks_.empty()) {
                        const auto pending = std::move(restored_tasks_.front());
                        restored_tasks_.pop_front();
                        busy_ = true;
                        lock.unlock();
                        // Resume unfinished protection from Memcached only. A
                        // coordinator restart does not query the backup database.
                        const auto value = background_.get(pending.primary, pending.key, deadline());
                        if (value.result != CacheResult::Hit || value.value.size() != pending.length ||
                            sha256(value.value) != pending.value_digest)
                            throw std::runtime_error("pending protection data unavailable after restart");
                        task = Task{pending.primary, pending.key_digest, pending.key, value.value};
                        have_task = true;
                    } else if (!queue_.empty()) {
                        task = std::move(queue_.front());
                        queue_.pop_front();
                        busy_ = true;
                        have_task = true;
                        condition_.notify_all();
                    } else if (drain_requested_) {
                        busy_ = true;
                        do_drain = true;
                    }
                }
                if (have_task) {
                    if (mode_ == "Rep3") replicate(task);
                    else if (mode_ != "Ideal") add_to_group(std::move(task));
                    std::lock_guard<std::mutex> lock(mutex_);
                    busy_ = false;
                }
                if (do_drain) {
                    flush_groups();
                    std::lock_guard<std::mutex> lock(mutex_);
                    busy_ = false;
                    drain_requested_ = false;
                    drain_done_ = true;
                    condition_.notify_all();
                }
            }
        } catch (const std::exception& e) {
            std::lock_guard<std::mutex> lock(mutex_);
            error_ = e.what();
            drain_done_ = true;
            condition_.notify_all();
        }
    }
    void replicate(const Task& task) {
        const auto started = std::chrono::steady_clock::now();
        for (auto target : replicas(task.primary, task.key_digest)) {
            set_background(target, task.key, task.value);
            remember_sample(target, task.key, task.value);
        }
        std::lock_guard<std::mutex> lock(mutex_);
        counters_.protection_processing_ns += elapsed_ns(started);
        ++counters_.protected_objects;
        counters_.replica_items += 2;
    }
    void add_to_group(Task task) {
        auto& block = active_[task.primary];
        block.push_back(Member{std::move(task.key), std::move(task.value)});
        if (block.size() == config_.coding.parameters.chunk_bytes / value_bytes_) {
            sealed_[task.primary].push_back(Block{task.primary, std::move(block)});
            block.clear();
            while (encode_group(true)) {}
        }
    }
    void flush_groups() {
        if (mode_ == "Rep3" || mode_ == "Ideal") return;
        for (auto& item : active_) if (!item.second.empty())
            sealed_[item.first].push_back(Block{item.first, std::move(item.second)});
        active_.clear();
        while (encode_group(false)) {}
    }
    std::vector<Bytes> rs_parity(const std::vector<Bytes>& data) const {
        if (data.size() != 4) throw std::runtime_error("invalid RS data count");
        const auto size = config_.coding.parameters.chunk_bytes;
        using Buffer = std::unique_ptr<char, decltype(&std::free)>;
        std::vector<Buffer> buffers;
        std::vector<char*> pointers;
        for (std::size_t i = 0; i < 6; ++i) {
            buffers.emplace_back(static_cast<char*>(std::aligned_alloc(64, size)), &std::free);
            if (!buffers.back()) throw std::bad_alloc();
            pointers.push_back(buffers.back().get());
            if (i < 4) std::copy(data[i].begin(), data[i].end(), pointers.back());
        }
        auto matrix = rs_matrix_;
        jerasure_matrix_encode(4, 2, 8, matrix.data(), pointers.data(),
                               pointers.data() + 4, static_cast<int>(size));
        std::vector<Bytes> parity;
        for (std::size_t i = 4; i < 6; ++i) {
            auto* begin = reinterpret_cast<const std::uint8_t*>(pointers[i]);
            parity.emplace_back(begin, begin + size);
        }
        return parity;
    }
    bool encode_group(bool full_only) {
        const std::size_t data_count = mode_ == "RS" ? 4 : 8;
        std::vector<NodeId> candidates;
        for (const auto& item : sealed_) if (!item.second.empty()) candidates.push_back(item.first);
        if (candidates.empty() || (full_only && candidates.size() < data_count)) return false;
        const auto sequence = ++group_sequence_;
        std::rotate(candidates.begin(),
                    candidates.begin() + (sequence - 1) % candidates.size(),
                    candidates.end());
        std::vector<Block> blocks;
        for (auto node : candidates) {
            if (blocks.size() == data_count) break;
            blocks.push_back(std::move(sealed_[node].front()));
            sealed_[node].pop_front();
        }
        std::set<NodeId> used;
        for (const auto& b : blocks) used.insert(b.node);
        for (const auto& node : config_.nodes) {
            if (blocks.size() == data_count) break;
            if (!used.count(node.id)) {
                blocks.push_back(Block{node.id, {}});
                used.insert(node.id);
            }
        }
        if (blocks.size() != data_count) throw std::runtime_error("not enough data nodes");
        const auto started = std::chrono::steady_clock::now();
        const auto size = config_.coding.parameters.chunk_bytes;
        std::vector<Bytes> data(data_count, Bytes(size, 0));
        Json data_placements = Json::array();
        std::uint64_t real_objects = 0, fillers = 0;
        std::uint64_t full_data_blocks = 0;
        const auto members_per_block = size / value_bytes_;
        for (std::size_t i = 0; i < blocks.size(); ++i) {
            if (blocks[i].members.size() == members_per_block) ++full_data_blocks;
            Json keys = Json::array();
            for (std::size_t j = 0; j < blocks[i].members.size(); ++j) {
                const auto& m = blocks[i].members[j];
                if (m.value.size() != value_bytes_) throw std::runtime_error("wrong staged value size");
                std::copy(m.value.begin(), m.value.end(), data[i].begin() + j * value_bytes_);
                keys.push_back(m.key);
                ++real_objects;
            }
            if (blocks[i].members.empty()) {
                const auto key = "hrkvbench:z:" + hex_encode(config_.dataset_id) + ":" +
                    std::to_string(sequence) + ":" + std::to_string(i);
                owned_.emplace_back(blocks[i].node, key);
                set_background(blocks[i].node, key, data[i]);
                remember_sample(blocks[i].node, key, data[i]);
                keys.push_back(key);
                ++fillers;
            }
            data_placements.push_back({{"node_id", blocks[i].node},
                {"row", mode_ == "RS" ? 0 : i / 4},
                {"column", mode_ == "RS" ? i : i % 4},
                {"sha256", hex_encode(sha256(data[i]))}, {"object_keys", keys},
                {"real_objects", blocks[i].members.size()},
                {"padded_bytes", size - blocks[i].members.size() * value_bytes_}});
        }
        std::vector<Bytes> parity;
        std::vector<BlockCoordinate> coordinates;
        if (mode_ == "RS") {
            parity = rs_parity(data);
            coordinates = {{0, 4}, {0, 5}};
        } else {
            const auto& coding = config_.coding.parameters;
            const auto all = codec_.encode(coding, data);
            if (all.size() != 20) throw std::runtime_error("wrong HRKV 4,2,2,2 layout");
            for (std::uint32_t row = 0; row < 4; ++row)
                for (std::uint32_t column = 0; column < coding.columns_in_row(row); ++column)
                    if (row >= 2 || column >= 4) {
                        const BlockCoordinate c{row, column};
                        coordinates.push_back(c);
                        parity.push_back(all[hrkv_block_index(coding, c)]);
                    }
            if (parity.size() != 12) throw std::runtime_error("HRKV parity count");
        }
        std::vector<NodeId> available;
        for (const auto& node : config_.nodes) if (!used.count(node.id)) available.push_back(node.id);
        if (available.size() <= parity.size()) throw std::runtime_error("no metadata node");
        std::rotate(available.begin(), available.begin() + (sequence - 1) % available.size(),
                    available.end());
        Json parity_placements = Json::array();
        for (std::size_t i = 0; i < parity.size(); ++i) {
            const auto key = "hrkvbench:p:" + hex_encode(config_.dataset_id) + ":" +
                std::to_string(sequence) + ":" + std::to_string(coordinates[i].row) + ":" +
                std::to_string(coordinates[i].column);
            owned_.emplace_back(available[i], key);
            set_background(available[i], key, parity[i]);
            remember_sample(available[i], key, parity[i]);
            parity_placements.push_back({{"node_id", available[i]}, {"key", key},
                {"row", coordinates[i].row}, {"column", coordinates[i].column},
                {"sha256", hex_encode(sha256(parity[i]))}});
        }
        const auto metadata_node = available[parity.size()];
        const auto metadata_key = "hrkvbench:m:" + hex_encode(config_.dataset_id) + ":" +
            std::to_string(sequence);
        Json manifest{{"format", "basic-request-protection-v2"},
            {"dataset_id", hex_encode(config_.dataset_id)}, {"sequence", sequence},
            {"system", mode_},
            {"configuration", mode_ == "RS" ? Json::array({4, 2}) : Json::array({4, 2, 2, 2})},
            {"layout", mode_ == "RS" ? "single_layer_rs_v1" : "hierarchical_data_only_v1"},
            {"block_bytes", size}, {"value_bytes", value_bytes_}, {"codec_profile", profile_},
            {"data_blocks", data_placements}, {"parity_blocks", parity_placements}};
        const auto encoded = manifest.dump();
        Bytes metadata(encoded.begin(), encoded.end());
        owned_.emplace_back(metadata_node, metadata_key);
        set_background(metadata_node, metadata_key, metadata);
        remember_sample(metadata_node, metadata_key, metadata);
        persist_metadata(Json{{"kind", "stripe"}, {"dataset", hex_encode(config_.dataset_id)},
            {"key", std::to_string(sequence)}, {"version", 1}, {"metadata", manifest}});
        {
            std::lock_guard<std::mutex> lock(metadata_mutex_);
            index_manifest(manifest);
        }
        {
            std::lock_guard<std::mutex> lock(mutex_);
            counters_.protection_processing_ns += elapsed_ns(started);
            counters_.protected_objects += real_objects;
            counters_.parity_items += parity.size();
            counters_.metadata_items += 1;
            counters_.manifest_key_bytes += metadata_key.size();
            counters_.manifest_value_bytes += encoded.size();
            counters_.filler_items += fillers;
            counters_.groups += 1;
            counters_.full_data_blocks += full_data_blocks;
            if (full_only && full_data_blocks == data_count) counters_.full_groups += 1;
        }
        return true;
    }
};

} // namespace

int main(int argc, char** argv) {
    try {
        const auto args = arguments(argc, argv);
        const auto value_bytes = std::stoull(args.at("--value-bytes"));
        auto config = cluster_config(args.at("--config"), value_bytes);
        const auto port = std::stoul(args.at("--port"));
        if (port == 0 || port > 65535) throw std::invalid_argument("port");
        Coordinator coordinator(config, args.at("--mode"), value_bytes);
        Socket listener(listen_at(args.at("--host"), args.at("--port")));
        std::cerr << Json{{"event", "BASIC_COORDINATOR_READY"}, {"status", "OK"},
            {"mode", args.at("--mode")}, {"host", args.at("--host")}, {"port", port},
            {"dataset_id", hex_encode(config.dataset_id)}}.dump() << std::endl;
        bool stopped = false;
        while (!stopped) {
            Socket client(::accept(listener.fd, nullptr, nullptr));
            if (client.fd < 0) throw std::runtime_error("accept failed");
            Lines input(client.fd);
            std::string line;
            while (input.next(line)) {
                std::string wire;
                try { wire = coordinator.handle(Json::parse(line)).dump(); }
                catch (const std::exception& e) {
                    wire = Json{{"status", "INVALID_ARGUMENT"}, {"error", e.what()}}.dump();
                }
                send_all(client.fd, wire + "\n");
                if (coordinator.stopping_service()) { stopped = true; break; }
            }
        }
        const auto report = coordinator.drain();
        std::filesystem::create_directories(args.at("--output"));
        std::ofstream out(std::filesystem::path(args.at("--output")) / "coordinator-summary.json");
        out << report.dump(2) << '\n';
        if (!out) throw std::runtime_error("cannot write coordinator summary");
        std::cerr << Json{{"event", "BASIC_COORDINATOR_STOPPED"},
            {"status", report.at("status")}}.dump() << std::endl;
        return report.at("status") == "OK" ? 0 : 2;
    } catch (const std::exception& e) {
        std::cerr << Json{{"event", "BASIC_COORDINATOR_FAILED"},
            {"error", e.what()}}.dump() << std::endl;
        return 2;
    }
}
