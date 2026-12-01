#pragma once
#include "hrkv/memcached_store.hpp"
#include "hrkv/metadata_store.hpp"
#include <memory>
namespace hrkv {
struct ServiceMetrics {
    std::uint64_t insert_calls{},read_calls{},inserts_ok{},replays{},update_calls{},updates_ok{},delete_calls{},deletes_ok{};
    std::uint64_t cache_reads{},mysql_reads{},not_found{},cache_corrupt{},cache_misses{},cache_errors{};
    std::uint64_t cache_write_attempts{},cache_writes{},refill_attempts{},refills{},mysql_lookup_calls{},mysql_value_bytes{};
    std::uint64_t hrkv_attempts{},degraded_reads{},hrkv_failures{},hrkv_row_reads{},hrkv_column_reads{},hrkv_fallbacks{};
    std::uint64_t hrkv_helper_gets{},hrkv_helper_payload_bytes{},hrkv_helper_socket_sent_bytes{},hrkv_helper_socket_received_bytes{};
    std::uint64_t hrkv_mathematical_input_bytes{},hrkv_elapsed_us{},hrkv_decode_us{};
};
// Local metadata is authoritative. SQL persistence is asynchronous and does not
// participate in cache operations, encoding, or ordinary repair.
class FoundationObjectService final : public ObjectService {
public:
    explicit FoundationObjectService(const Config&,std::unique_ptr<CacheStore> cache={},bool read_only=false);
    ~FoundationObjectService() override;
    InsertResponse insert(const InsertRequest&,Deadline) override;
    InsertResponse update(const InsertRequest&,Deadline) override;
    InsertResponse erase(const ReadRequest&,Deadline) override;
    ReadResponse read(const ReadRequest&,Deadline) override;
    // Internal last-resort recovery may address retained physical records.
    ReadResponse recover(const ObjectIndex&,Deadline);
    EncodingResult encode_pending(Deadline);
    EncodingResult drain(Deadline);
    ServiceMetrics metrics() const;
    CacheMetrics cache_metrics() const;
    std::uint64_t directory_size() const;
    std::uint64_t pending_persistence() const;
    GroupingLoad grouping() const;
    EncodingLoad encoding() const;
    bool encoded(const ObjectIdentity&) const;
private:
    InsertResponse write(const InsertRequest&,Deadline,bool update);
    struct Impl;
    std::unique_ptr<Impl> impl_;
};
}
