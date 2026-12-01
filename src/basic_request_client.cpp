#include "hrkv/base64.hpp"
#include "hrkv/hash.hpp"
#include <nlohmann/json.hpp>

#include <algorithm>
#include <cerrno>
#include <chrono>
#include <csignal>
#include <cstdint>
#include <cstring>
#include <fstream>
#include <iomanip>
#include <iostream>
#include <map>
#include <netdb.h>
#include <netinet/tcp.h>
#include <numeric>
#include <stdexcept>
#include <string>
#include <sys/socket.h>
#include <sys/time.h>
#include <unistd.h>
#include <utility>
#include <vector>

using Json = nlohmann::json;
using namespace hrkv;
using Clock = std::chrono::steady_clock;

namespace {
std::uint64_t number(const std::string& value) {
    std::size_t used = 0;
    const auto n = std::stoull(value, &used);
    if (used != value.size()) throw std::invalid_argument("invalid integer argument");
    return n;
}
std::map<std::string, std::string> arguments(int argc, char** argv) {
    std::map<std::string, std::string> out;
    for (int i = 1; i < argc; i += 2) {
        if (i + 1 == argc || !out.emplace(argv[i], argv[i + 1]).second)
            throw std::invalid_argument("arguments must be unique option/value pairs");
    }
    for (const auto& entry : out)
        if (entry.first != "--host" && entry.first != "--port" && entry.first != "--dataset-id"
            && entry.first != "--run-id" && entry.first != "--trace" && entry.first != "--output"
            && entry.first != "--value-bytes" && entry.first != "--count" && entry.first != "--read-seeds"
            && entry.first != "--timeout-seconds" && entry.first != "--phase-order")
            throw std::invalid_argument("unknown argument: " + entry.first);
    for (const auto* required : {"--host", "--port", "--dataset-id", "--run-id", "--trace",
                                 "--output", "--value-bytes", "--count", "--read-seeds"})
        if (!out.count(required)) throw std::invalid_argument(std::string("missing ") + required);
    return out;
}
std::uint64_t elapsed_ns(Clock::time_point start, Clock::time_point end) {
    return static_cast<std::uint64_t>(std::chrono::duration_cast<std::chrono::nanoseconds>(end - start).count());
}
Bytes value_for(std::uint64_t index, std::size_t size) {
    std::string input("basic-request-value-v1\0", 23);
    for (int shift = 56; shift >= 0; shift -= 8) input.push_back(static_cast<char>(index >> shift));
    const auto digest = sha256(input);
    Bytes value(size);
    for (std::size_t i = 0; i < size; ++i) value[i] = digest[i % digest.size()];
    return value;
}
std::string request_id(const std::string& run_id, char phase, std::uint64_t sequence) {
    std::string input("basic-request-client-v1\0", 24);
    input += run_id;
    input.push_back(phase);
    for (int shift = 56; shift >= 0; shift -= 8) input.push_back(static_cast<char>(sequence >> shift));
    const auto digest = sha256(input);
    Id128 id{};
    std::copy_n(digest.begin(), id.size(), id.begin());
    return hex_encode(id);
}
class Connection {
    int fd_{-1};
    std::string buffered_;
public:
    Connection(const std::string& host, const std::string& port, std::uint64_t timeout_seconds) {
        addrinfo hints{};
        hints.ai_family = AF_UNSPEC;
        hints.ai_socktype = SOCK_STREAM;
        hints.ai_protocol = IPPROTO_TCP;
        addrinfo* resolved = nullptr;
        if (::getaddrinfo(host.c_str(), port.c_str(), &hints, &resolved) != 0)
            throw std::runtime_error("cannot resolve coordinator address");
        for (auto* address = resolved; address; address = address->ai_next) {
            fd_ = ::socket(address->ai_family, address->ai_socktype, address->ai_protocol);
            if (fd_ < 0) continue;
            if (::connect(fd_, address->ai_addr, address->ai_addrlen) == 0) break;
            ::close(fd_);
            fd_ = -1;
        }
        ::freeaddrinfo(resolved);
        if (fd_ < 0) throw std::runtime_error("cannot connect to coordinator");
        int enabled = 1;
        if (::setsockopt(fd_, IPPROTO_TCP, TCP_NODELAY, &enabled, sizeof(enabled)) != 0)
            throw std::runtime_error("cannot set TCP_NODELAY");
        timeval timeout{static_cast<time_t>(timeout_seconds), 0};
        if (::setsockopt(fd_, SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof(timeout)) != 0
            || ::setsockopt(fd_, SOL_SOCKET, SO_SNDTIMEO, &timeout, sizeof(timeout)) != 0)
            throw std::runtime_error("cannot set socket timeout");
    }
    ~Connection() { if (fd_ >= 0) ::close(fd_); }
    Connection(const Connection&) = delete;
    Connection& operator=(const Connection&) = delete;
    Json request(const Json& message, Clock::time_point* arrived = nullptr) {
        const auto wire = message.dump() + '\n';
        std::size_t sent = 0;
        while (sent < wire.size()) {
            const auto n = ::send(fd_, wire.data() + sent, wire.size() - sent, MSG_NOSIGNAL);
            if (n < 0 && errno == EINTR) continue;
            if (n <= 0) throw std::runtime_error("coordinator request send failed");
            sent += static_cast<std::size_t>(n);
        }
        for (;;) {
            const auto end = buffered_.find('\n');
            if (end != std::string::npos) {
                if (arrived) *arrived = Clock::now();
                auto line = buffered_.substr(0, end);
                buffered_.erase(0, end + 1);
                return Json::parse(line);
            }
            if (buffered_.size() > 1048576) throw std::runtime_error("coordinator response too large");
            char chunk[8192];
            const auto n = ::recv(fd_, chunk, sizeof(chunk), 0);
            if (n < 0 && errno == EINTR) continue;
            if (n <= 0) throw std::runtime_error("coordinator response receive failed");
            buffered_.append(chunk, static_cast<std::size_t>(n));
        }
    }
};
Json object_request(const std::string& dataset, const std::string& run_id,
                    char phase, std::uint64_t sequence, bool insert, std::uint32_t index,
                    std::size_t value_bytes) {
    const std::string table = phase == 's' || phase == 'r' ? "basic-seed" : "basic-write";
    const std::string key = std::to_string(index);
    Json request{{"format_version", std::uint64_t(1)}, {"op", insert ? "INSERT" : "READ"},
                 {"dataset_id", dataset}, {"request_id", request_id(run_id, phase, sequence)},
                 {"table_b64", base64_encode(Bytes(table.begin(), table.end()))},
                 {"key_b64", base64_encode(Bytes(key.begin(), key.end()))}};
    if (insert) request["value_b64"] = base64_encode(value_for(index, value_bytes));
    return request;
}
Json checked_object_reply(Connection& connection, const Json& request, bool read,
                          std::uint32_t index, std::size_t value_bytes,
                          Clock::time_point* arrived = nullptr) {
    auto reply = connection.request(request, arrived);
    if (reply.value("status", std::string()) != "OK"
        || reply.value("request_id", std::string()) != request.at("request_id").get<std::string>()
        || reply.value("op", std::string()) != request.at("op").get<std::string>())
        throw std::runtime_error("coordinator rejected or mismatched object response: " + reply.dump());
    if (read) {
        if (reply.value("source", std::string()) != "CACHE"
            || base64_decode(reply.at("value_b64").get<std::string>()) != value_for(index, value_bytes))
            throw std::runtime_error("READ returned wrong source or value");
    }
    return reply;
}
Json control(Connection& connection, const char* operation) {
    auto reply = connection.request(Json{{"op", operation}});
    if (reply.value("status", std::string()) != "OK")
        throw std::runtime_error(std::string(operation) + " failed: " + reply.dump());
    return reply;
}
std::uint64_t counter(const Json& stats, const char* name) {
    return stats.at(name).get<std::uint64_t>();
}
std::uint64_t delta(const Json& before, const Json& after, const char* name) {
    const auto a = counter(after, name), b = counter(before, name);
    if (a < b) throw std::runtime_error(std::string("counter moved backwards: ") + name);
    return a - b;
}
Json latency(const std::vector<std::uint64_t>& samples) {
    if (samples.empty()) return {{"samples", 0}, {"mean_us", nullptr}, {"p95_us", nullptr}, {"p99_us", nullptr}};
    std::vector<std::uint64_t> sorted = samples;
    std::sort(sorted.begin(), sorted.end());
    const long double sum = std::accumulate(sorted.begin(), sorted.end(), static_cast<long double>(0));
    return {{"samples", sorted.size()}, {"mean_us", static_cast<double>(sum / sorted.size() / 1000)},
            {"p95_us", static_cast<double>(sorted[(95 * sorted.size() + 99) / 100 - 1]) / 1000},
            {"p99_us", static_cast<double>(sorted[(99 * sorted.size() + 99) / 100 - 1]) / 1000}};
}
void write_json(const std::string& path, const Json& result) {
    std::ofstream out(path);
    if (!out) throw std::runtime_error("cannot open result output");
    out << result.dump(2) << '\n';
    if (!out) throw std::runtime_error("cannot write result output");
}
int run(int argc, char** argv) {
    const auto args = arguments(argc, argv);
    const auto dataset = args.at("--dataset-id");
    const auto run_id = args.at("--run-id");
    (void)parse_id128(dataset);
    (void)parse_id128(run_id);
    const auto value_bytes = number(args.at("--value-bytes"));
    const auto count = number(args.at("--count"));
    const auto read_seeds = number(args.at("--read-seeds"));
    const auto timeout_seconds = args.count("--timeout-seconds") ? number(args.at("--timeout-seconds")) : 1800;
    const auto phase_order = args.count("--phase-order") ? args.at("--phase-order") : "interleaved";
    if (phase_order != "interleaved" && phase_order != "writes-then-reads")
        throw std::invalid_argument("invalid phase order");
    if (!value_bytes || !count || count > UINT32_MAX || read_seeds > count || !timeout_seconds)
        throw std::invalid_argument("invalid request counts or sizes");
    const auto expected_writes = count - read_seeds;
    const bool read_from_writes = phase_order == "writes-then-reads" && expected_writes != 0;
    const auto preload_count = read_from_writes ? 0 : read_seeds;
    const auto port = number(args.at("--port"));
    if (!port || port > 65535) throw std::invalid_argument("invalid port");
    std::ifstream trace(args.at("--trace"), std::ios::binary);
    if (!trace) throw std::runtime_error("cannot open trace");
    Connection connection(args.at("--host"), args.at("--port"), timeout_seconds);
    try {
    for (std::uint64_t i = 0; i < preload_count; ++i) {
        auto request = object_request(dataset, run_id, 's', i, true, static_cast<std::uint32_t>(i), value_bytes);
        checked_object_reply(connection, request, false, 0, value_bytes);
        if ((i + 1) % 100000 == 0)
            std::cerr << Json{{"event", "preload_progress"}, {"completed", i + 1},
                              {"total", preload_count}}.dump() << std::endl;
    }
    control(connection, "DRAIN");
    const auto before = control(connection, "STATS");
    std::vector<std::uint64_t> write_latencies, read_latencies;
    write_latencies.reserve(static_cast<std::size_t>(count - read_seeds));
    read_latencies.reserve(static_cast<std::size_t>(read_seeds));
    std::uint64_t writes = 0, reads = 0, service_insert_us = 0, service_read_us = 0;
    Clock::time_point started{};
    auto issue = [&](std::uint64_t sequence, bool insert, std::uint32_t index) {
        auto request = object_request(dataset, run_id,
                                      insert ? 'w' : (read_from_writes ? 'q' : 'r'),
                                      sequence, insert, index, value_bytes);
        const auto begin = Clock::now();
        if (phase_order == "interleaved" && sequence == 0) started = begin;
        Clock::time_point arrived;
        const auto reply = checked_object_reply(connection, request, !insert, index, value_bytes, &arrived);
        if (insert) {
            ++writes;
            write_latencies.push_back(elapsed_ns(begin, arrived));
            service_insert_us += reply.at("elapsed_us").get<std::uint64_t>();
        } else {
            ++reads;
            read_latencies.push_back(elapsed_ns(begin, arrived));
            service_read_us += reply.at("elapsed_us").get<std::uint64_t>();
        }
    };
    std::uint64_t foreground_ns = 0, write_phase_ns = 0, read_phase_ns = 0;
    if (phase_order == "interleaved") {
        for (std::uint64_t sequence = 0; sequence < count; ++sequence) {
            unsigned char item[5];
            if (!trace.read(reinterpret_cast<char*>(item), sizeof(item)))
                throw std::runtime_error("trace ended before request count");
            const auto index = (std::uint32_t(item[1]) << 24) | (std::uint32_t(item[2]) << 16)
                             | (std::uint32_t(item[3]) << 8) | std::uint32_t(item[4]);
            if (item[0] > 1 || (item[0] == 0 && index != writes)
                || (item[0] == 1 && index >= read_seeds))
                throw std::runtime_error("trace operation or target invalid");
            const bool insert = item[0] == 0;
            issue(sequence, insert, index);
            if ((sequence + 1) % 100000 == 0)
                std::cerr << Json{{"event", "measure_progress"}, {"completed", sequence + 1},
                                  {"total", count}}.dump() << std::endl;
        }
        if (trace.peek() != std::char_traits<char>::eof())
            throw std::runtime_error("trace has trailing bytes");
        control(connection, "DRAIN");
        foreground_ns = elapsed_ns(started, Clock::now());
    } else {
        // Preserve the trace's request identities while separating its writes
        // from reads. Validate the full trace before starting either phase.
        std::vector<std::pair<bool, std::uint32_t>> requests;
        requests.reserve(static_cast<std::size_t>(count));
        std::uint64_t trace_writes = 0, trace_reads = 0;
        for (std::uint64_t sequence = 0; sequence < count; ++sequence) {
            unsigned char item[5];
            if (!trace.read(reinterpret_cast<char*>(item), sizeof(item)))
                throw std::runtime_error("trace ended before request count");
            const auto index = (std::uint32_t(item[1]) << 24) | (std::uint32_t(item[2]) << 16)
                             | (std::uint32_t(item[3]) << 8) | std::uint32_t(item[4]);
            if (item[0] > 1 || (item[0] == 0 && index != trace_writes)
                || (item[0] == 1 && index >= (read_from_writes ? expected_writes : read_seeds)))
                throw std::runtime_error("trace operation or target invalid");
            requests.emplace_back(item[0] == 0, index);
            if (item[0] == 0) ++trace_writes;
            else ++trace_reads;
        }
        if (trace.peek() != std::char_traits<char>::eof())
            throw std::runtime_error("trace has trailing bytes");
        if (trace_writes + trace_reads != count || trace_reads != read_seeds)
            throw std::runtime_error("trace ratio mismatch");
        Clock::time_point write_started{};
        for (std::uint64_t sequence = 0; sequence < count; ++sequence) {
            if (!requests[sequence].first) continue;
            if (writes == 0) write_started = Clock::now();
            issue(sequence, true, requests[sequence].second);
            if (writes % 100000 == 0)
                std::cerr << Json{{"event", "write_progress"}, {"completed", writes},
                                  {"total", trace_writes}}.dump() << std::endl;
        }
        control(connection, "DRAIN");
        if (writes) write_phase_ns = elapsed_ns(write_started, Clock::now());
        const auto after_writes = control(connection, "STATS");
        const auto mode_after_writes = before.at("mode").get<std::string>();
        if (delta(before, after_writes, "insert_ok") != writes
            || delta(before, after_writes, "protected_objects") !=
                (mode_after_writes == "Ideal" ? 0 : writes)
            || counter(after_writes, "pending_tasks") != 0
            || !after_writes.at("background_error").is_null())
            throw std::runtime_error("measured writes were not fully protected before reads");
        Clock::time_point read_started{};
        for (std::uint64_t sequence = 0; sequence < count; ++sequence) {
            if (requests[sequence].first) continue;
            if (reads == 0) read_started = Clock::now();
            issue(sequence, false, requests[sequence].second);
            if (reads % 100000 == 0)
                std::cerr << Json{{"event", "read_progress"}, {"completed", reads},
                                  {"total", trace_reads}}.dump() << std::endl;
        }
        const auto read_finished = Clock::now();
        if (reads) read_phase_ns = elapsed_ns(read_started, read_finished);
        control(connection, "DRAIN");
        foreground_ns = writes && reads ? elapsed_ns(write_started, read_finished)
                      : writes ? write_phase_ns : read_phase_ns;
    }
    if (writes + reads != count || reads != read_seeds)
        throw std::runtime_error("trace ratio mismatch");
    const auto after = control(connection, "STATS");
    const auto background_sets = delta(before, after, "replica_items")
        + delta(before, after, "parity_items")
        + delta(before, after, "filler_items")
        + delta(before, after, "metadata_items");
    if (delta(before, after, "insert_ok") != writes || delta(before, after, "read_ok") != reads
        || delta(before, after, "cache_set_commands") != writes + background_sets
        || delta(before, after, "cache_get_commands") != reads
        || counter(after, "pending_tasks") != 0 || !after.at("background_error").is_null())
        throw std::runtime_error("server count or protection status mismatch: expected writes="
            + std::to_string(writes) + " reads=" + std::to_string(reads)
            + " background_sets=" + std::to_string(background_sets)
            + " before=" + before.dump() + " after=" + after.dump());
    const auto protected_objects = delta(before, after, "protected_objects");
    const auto mode = before.at("mode").get<std::string>();
    if (after.at("mode") != mode || protected_objects != (mode == "Ideal" ? 0 : writes))
        throw std::runtime_error("protected object count mismatch");
    const auto groups = delta(before, after, "groups");
    const auto full_groups = delta(before, after, "full_groups");
    const auto full_data_blocks = delta(before, after, "full_data_blocks");
    const auto parity_items = delta(before, after, "parity_items");
    const auto replica_items = delta(before, after, "replica_items");
    const auto metadata_items = delta(before, after, "metadata_items");
    if ((mode == "Ideal" && (groups || parity_items || replica_items || metadata_items))
        || (mode == "Rep3" && (groups || parity_items || metadata_items || replica_items != 2 * writes))
        || (mode == "RS" && (((groups == 0) != (writes == 0))
            || parity_items != 2 * groups || metadata_items != groups))
        || (mode == "HRKV" && (((groups == 0) != (writes == 0))
            || parity_items != 12 * groups || metadata_items != groups)))
        throw std::runtime_error("mode-specific protection accounting mismatch");
    if (full_groups > groups || full_data_blocks < full_groups * (mode == "RS" ? 4 : mode == "HRKV" ? 8 : 0))
        throw std::runtime_error("full coding group accounting mismatch");
    const auto protection_ns = delta(before, after, "protection_processing_ns");
    const auto protection_verification = control(connection, "VERIFY");
    if (counter(protection_verification, "verified") != counter(protection_verification, "sample_count"))
        throw std::runtime_error("protection sample verification incomplete");
    std::uint64_t sample_verified = 0;
    const auto read_sample_pool = read_from_writes ? writes : reads;
    const auto read_sample_count = std::min<std::uint64_t>(reads, 32);
    for (std::uint64_t sample = 0; sample < read_sample_count; ++sample) {
        const auto index = read_sample_count == 1 ? 0 : sample * (read_sample_pool - 1)
                         / (read_sample_count - 1);
        auto request = object_request(dataset, run_id, read_from_writes ? 'q' : 'r',
                                      count + sample, false,
                                      static_cast<std::uint32_t>(index), value_bytes);
        checked_object_reply(connection, request, true, static_cast<std::uint32_t>(index), value_bytes);
        ++sample_verified;
    }
    for (std::uint64_t sample = 0; sample < std::min<std::uint64_t>(writes, 32); ++sample) {
        const auto index = writes == 1 ? 0 : sample * (writes - 1) / (std::min<std::uint64_t>(writes, 32) - 1);
        auto request = object_request(dataset, run_id, 'v', count + sample, false,
                                      static_cast<std::uint32_t>(index), value_bytes);
        checked_object_reply(connection, request, true, static_cast<std::uint32_t>(index), value_bytes);
        ++sample_verified;
    }
    const auto cleanup = control(connection, "CLEANUP");
    if (counter(cleanup, "expected") != counter(cleanup, "deleted"))
        throw std::runtime_error("cleanup did not delete every owned item");
    const auto write_sum = std::accumulate(write_latencies.begin(), write_latencies.end(), static_cast<long double>(0));
    auto result = Json{
        {"status", "PASS"}, {"request_count", count}, {"write_count", writes}, {"read_count", reads},
        {"value_bytes", value_bytes}, {"read_seed_objects", preload_count}, {"client_concurrency", 1},
        {"phase_order", phase_order},
        {"sample_verified", sample_verified},
        {"elapsed_seconds", static_cast<double>(foreground_ns) / 1e9},
        {"write_phase_elapsed_seconds", phase_order == "writes-then-reads" && writes
            ? Json(static_cast<double>(write_phase_ns) / 1e9) : Json(nullptr)},
        {"read_phase_elapsed_seconds", phase_order == "writes-then-reads" && reads
            ? Json(static_cast<double>(read_phase_ns) / 1e9) : Json(nullptr)},
        {"write_phase_throughput_ops_s", phase_order == "writes-then-reads" && writes
            ? Json(static_cast<double>(writes) * 1e9 / write_phase_ns) : Json(nullptr)},
        {"read_phase_throughput_ops_s", phase_order == "writes-then-reads" && reads
            ? Json(static_cast<double>(reads) * 1e9 / read_phase_ns) : Json(nullptr)},
        {"throughput_ops_s", static_cast<double>(count) * 1e9 / foreground_ns},
        {"write_protection_latency_mean_us", writes
            ? Json(static_cast<double>((phase_order == "writes-then-reads"
                ? static_cast<long double>(write_phase_ns) : write_sum + protection_ns)
                / writes / 1000)) : Json(nullptr)},
        {"read_latency_mean_us", phase_order == "writes-then-reads" && reads
            ? Json(static_cast<double>(read_phase_ns) / reads / 1000)
            : latency(read_latencies).at("mean_us")},
        {"read_service_latency_mean_us", reads ? Json(static_cast<double>(service_read_us) / reads) : Json(nullptr)},
        {"write_latency", latency(write_latencies)}, {"read_latency", latency(read_latencies)},
        {"accounting", {{"write_ack_total_ns", static_cast<std::uint64_t>(write_sum)},
                        {"service_insert_elapsed_total_us", service_insert_us},
                        {"service_read_elapsed_total_us", service_read_us},
                        {"protection_processing_ns", protection_ns},
                        {"protected_objects", protected_objects},
                        {"groups", groups},
                        {"full_groups", full_groups},
                        {"full_data_blocks", full_data_blocks},
                        {"cache_get_commands", delta(before, after, "cache_get_commands")},
                        {"cache_set_commands", delta(before, after, "cache_set_commands")},
                        {"parity_items", parity_items},
                        {"replica_items", replica_items},
                        {"metadata_items", metadata_items},
                        {"filler_items", delta(before, after, "filler_items")}}},
        {"protection_verification", protection_verification}, {"cleanup", cleanup},
        {"stats_before", before}, {"stats_after", after}
    };
    result["stop"] = control(connection, "STOP");
    write_json(args.at("--output"), result);
    std::cout << Json{{"status", "PASS"}, {"requests", count}, {"throughput_ops_s", result.at("throughput_ops_s")}}.dump() << '\n';
    return 0;
    } catch (...) {
        // Persist cleanup evidence so a later --resume can distinguish a safe
        // retry from an incomplete trial that still owns cache items.
        Json recovery{{"status", "INCOMPLETE"}};
        try { recovery["drain"] = control(connection, "DRAIN"); }
        catch (const std::exception& e) { recovery["drain_error"] = e.what(); }
        try { recovery["cleanup"] = control(connection, "CLEANUP"); }
        catch (const std::exception& e) { recovery["cleanup_error"] = e.what(); }
        try { recovery["stop"] = control(connection, "STOP"); }
        catch (const std::exception& e) { recovery["stop_error"] = e.what(); }
        try {
            if (recovery.contains("drain") && recovery.contains("cleanup") && recovery.contains("stop")
                && counter(recovery.at("cleanup"), "expected") == counter(recovery.at("cleanup"), "deleted"))
                recovery["status"] = "PASS";
        } catch (const std::exception&) {}
        try { write_json(args.at("--output") + ".failure-cleanup.json", recovery); }
        catch (const std::exception&) {}
        throw;
    }
}
} // namespace

int main(int argc, char** argv) {
    std::signal(SIGPIPE, SIG_IGN);
    try { return run(argc, argv); }
    catch (const std::exception& e) {
        std::cerr << Json{{"status", "FAIL"}, {"error", e.what()}}.dump() << '\n';
        return 2;
    }
}
