#pragma once

#include "hrkv/config.hpp"
#include "hrkv/contracts.hpp"
#include <nlohmann/json.hpp>
#include <memory>

namespace hrkv {

// Local foreground state is authoritative. This queue mirrors successful
// mutations to MySQL without holding up requests or encoding/repair work.
class AsyncPersistence {
public:
    explicit AsyncPersistence(const Config&, const std::string& queue_namespace = "coordinator");
    ~AsyncPersistence();
    AsyncPersistence(const AsyncPersistence&) = delete;
    AsyncPersistence& operator=(const AsyncPersistence&) = delete;

    // kind: object, head, chunk, stripe. Object events include value_b64;
    // all events include dataset, key, version and an opaque metadata object.
    void enqueue(const nlohmann::json&);
    CacheRead fetch_value(const ObjectIndex&, Deadline);
    // Last-resort recovery can read a backup without opening a writer queue.
    static CacheRead read_backup(const Config&, const ObjectIndex&, Deadline);
    std::uint64_t pending() const;
    bool flush(Deadline); // Explicit administrative drain, never a foreground acknowledgment.

    static void initialize_schema(const Config&);
    static bool check_database(const Config&);

private:
    struct Impl;
    std::unique_ptr<Impl> impl_;
};

} // namespace hrkv
