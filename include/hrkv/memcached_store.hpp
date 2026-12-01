#pragma once

#include "hrkv/config.hpp"
#include "hrkv/contracts.hpp"

#include <map>
#include <memory>
#include <string_view>

namespace hrkv {

struct CacheMetrics {
    std::uint64_t get_calls{}, set_calls{}, inspection_calls{};
    // get_calls/set_calls count objects, including batch operations. These
    // counters distinguish actual GET commands and submitted SET windows.
    std::uint64_t get_commands{}, set_pipeline_batches{};
    std::uint64_t hits{}, misses{}, stored{}, rejected{}, unavailable{}, protocol_errors{};
    std::uint64_t connections_opened{}, connections_closed{};
    // Actual successful send/recv bytes at the socket boundary, including errors.
    std::uint64_t socket_sent_bytes{}, socket_received_bytes{};
    std::uint64_t set_payload_sent_bytes{}, get_payload_received_bytes{};
};

inline constexpr std::size_t cache_batch_items = 64;
inline constexpr std::size_t cache_batch_bytes = 256 * 1024;

struct CacheSetItem {
    std::string key;
    // Borrowed until set_many returns; binary-safe, including empty values.
    std::string_view value;
};

struct CacheInspection {
    Status status{Status::BackendUnavailable};
    std::string error_code;
    std::string version;
    std::map<std::string, std::string> settings;
    std::map<std::string, std::string> stats;
    std::vector<std::string> mismatches;
};

// Linux/POSIX, single-threaded, one reusable nonblocking TCP connection per node.
// DNS resolves at construction. Operations use cached addresses and one absolute
// deadline, never reset by partial progress. No health-based rerouting or retries.
class MemcachedStore final : public CacheStore {
public:
    explicit MemcachedStore(const Config&);
    ~MemcachedStore() override;
    MemcachedStore(const MemcachedStore&) = delete;
    MemcachedStore& operator=(const MemcachedStore&) = delete;

    CacheRead get(NodeId, const std::string& internal_key, Deadline) override;
    CacheResult set(NodeId, const std::string& internal_key, const Bytes&, Deadline) override;
    // Results retain input order. Missing keys are MISS. Duplicate GET keys or
    // invalid inputs reject the complete call before sending. Windows share
    // one absolute deadline; a failed/incomplete window closes its connection.
    std::vector<CacheRead> get_many(NodeId, const std::vector<std::string>&, Deadline);
    // Bounded scatter/gather pipeline, with one checked reply per SET. This
    // is not an atomic transaction and never retries ambiguous writes.
    std::vector<CacheResult> set_many(NodeId, const std::vector<CacheSetItem>&, Deadline);
    CacheInspection inspect(NodeId, Deadline);
    CacheMetrics metrics() const;
    CacheMetrics node_metrics(NodeId) const;
    void disconnect(NodeId);

private:
    struct Impl;
    std::unique_ptr<Impl> impl_;
};

const char* cache_result_name(CacheResult);

} // namespace hrkv
