#include "hrkv/persistence.hpp"
#include "hrkv/base64.hpp"
#include "hrkv/hash.hpp"
#include "../src/backup_backend.hpp"
#include <atomic>
#ifdef NDEBUG
#undef NDEBUG
#endif
#include <cassert>
#include <fstream>
#include <mutex>
#include <thread>

using Json = nlohmann::json;
namespace {
std::atomic<bool> available{false};
std::atomic<unsigned> fetches{0};
std::mutex records_mutex;
std::vector<Json> records;
hrkv::Bytes stored_value{1, 2, 3, 4};
class Backend final : public hrkv::BackupBackend {
public:
    bool store(const Json& event) override {
        if (!available) throw std::runtime_error("offline");
        std::lock_guard<std::mutex> lock(records_mutex);
        records.push_back(event);
        return true;
    }
};
Json event(const hrkv::Config& config, const std::string& kind, unsigned version) {
    Json result{{"kind", kind}, {"dataset", hrkv::hex_encode(config.dataset_id)},
        {"key", hrkv::hex_encode(hrkv::sha256("key"))}, {"version", version},
        {"metadata", {{"version", version}, {"deleted", false}}}};
    if (kind == "object") result["value_b64"] = hrkv::base64_encode(stored_value);
    return result;
}
}

namespace hrkv {
std::unique_ptr<BackupBackend> make_mysql_backup(const Config&) { return std::make_unique<Backend>(); }
CacheRead fetch_mysql_backup(const Config&, const ObjectIndex&, Deadline) {
    ++fetches;
    return {CacheResult::Hit, stored_value, stored_value.size()};
}
void initialize_mysql_backup(const Config&) {}
bool check_mysql_backup(const Config&) { return available; }
}

int main() {
    using namespace hrkv;
    const auto unique = std::to_string(std::chrono::steady_clock::now().time_since_epoch().count());
    const auto root = std::filesystem::temp_directory_path() / ("hrkv-async-backup-test-" + unique);
    Config config;
    config.project_root = root;
    config.dataset_id = parse_id128("0123456789abcdef0123456789abcdef");
    config.objects.max_value_bytes = 1024;
    auto deadline = [] { return std::chrono::steady_clock::now() + std::chrono::seconds(3); };
    {
        const auto start = std::chrono::steady_clock::now();
        AsyncPersistence queue(config);
        queue.enqueue(event(config, "object", 1));
        queue.enqueue(event(config, "head", 1));
        queue.enqueue(event(config, "object", 2));
        queue.enqueue(event(config, "head", 2));
        auto deletion = event(config, "head", 3);
        deletion["metadata"]["deleted"] = true;
        queue.enqueue(deletion);
        assert(queue.pending() == 5);
        assert(std::chrono::steady_clock::now() - start < std::chrono::seconds(1));
        assert(!queue.flush(std::chrono::steady_clock::now() + std::chrono::milliseconds(10)));
        assert(fetches == 0); // Mutations and drain retries never fetch fallback values.
        bool conflict = false;
        try { AsyncPersistence second_writer(config); }
        catch (const ConfigError&) { conflict = true; }
        assert(conflict);
    }
    {
        AsyncPersistence queue(config);
        assert(queue.pending() == 5); // Pending INSERT/UPDATE/DELETE survive a process lifecycle.
        available = true;
        assert(queue.flush(deadline()));
        assert(queue.pending() == 0);
        std::lock_guard<std::mutex> lock(records_mutex);
        assert(records.size() == 5);
        assert(records[0]["kind"] == "object" && records[1]["kind"] == "head");
        assert(records[2]["version"] == 2 && records[3]["version"] == 2);
        assert(records[4]["metadata"]["deleted"] == true);
        for (std::size_t i = 1; i < records.size(); ++i)
            assert(records[i]["revision"].get<std::uint64_t>() > records[i-1]["revision"].get<std::uint64_t>());
        ObjectIndex index;
        index.identity.dataset_id = config.dataset_id;
        index.value_digest = sha256(stored_value);
        index.value_length_bytes = stored_value.size();
        assert(queue.fetch_value(index, deadline()).result == CacheResult::Hit);
        assert(fetches == 1);
        // A last-resort reader neither takes the queue writer lock nor creates
        // its own outbox; it remains usable while the coordinator is running.
        assert(AsyncPersistence::read_backup(config, index, deadline()).result == CacheResult::Hit);
        assert(fetches == 2);
    }
    available = false;
    {
        AsyncPersistence queue(config);
        assert(queue.pending() == 0); // Acknowledged records are not replayed.
        queue.enqueue(event(config, "head", 4));
        bool invalid = false;
        auto bad = event(config, "head", 1); bad["version"] = -1;
        try { queue.enqueue(bad); } catch (const ConfigError&) { invalid = true; }
        assert(invalid && queue.pending() == 1);
    }
    const auto journal = root / "runtime" / "persistence" / hex_encode(config.dataset_id) /
        "coordinator" / "outbox.jsonl";
    { std::ofstream append(journal, std::ios::binary | std::ios::app); append << "{\"interrupted_append\":"; }
    {
        AsyncPersistence queue(config);
        assert(queue.pending() == 1);
        available = true;
        assert(queue.flush(deadline()));
    }
    // The path is generated beneath the temporary directory and never supplied externally.
    std::filesystem::remove_all(root);
    return 0;
}
