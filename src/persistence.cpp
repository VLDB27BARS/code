#include "hrkv/persistence.hpp"
#include "hrkv/base64.hpp"
#include "hrkv/hash.hpp"
#include "backup_backend.hpp"

#include <algorithm>
#include <condition_variable>
#include <fstream>
#include <mutex>
#include <set>
#include <thread>
#ifdef _WIN32
#ifndef NOMINMAX
#define NOMINMAX
#endif
#include <windows.h>
#else
#include <fcntl.h>
#include <sys/file.h>
#include <unistd.h>
#endif

namespace hrkv {
namespace {
using Json = nlohmann::json;
std::uint64_t clock_revision() {
    return static_cast<std::uint64_t>(std::chrono::duration_cast<std::chrono::microseconds>(
        std::chrono::system_clock::now().time_since_epoch()).count());
}

class WriterLock {
public:
    explicit WriterLock(const std::filesystem::path& path) {
#ifdef _WIN32
        handle_ = CreateFileW(path.c_str(), GENERIC_READ | GENERIC_WRITE, 0, nullptr,
                              OPEN_ALWAYS, FILE_ATTRIBUTE_NORMAL, nullptr);
        if (handle_ == INVALID_HANDLE_VALUE) throw ConfigError("Backup queue already has a writer");
#else
        fd_ = ::open(path.c_str(), O_CREAT | O_RDWR, 0600);
        if (fd_ < 0 || flock(fd_, LOCK_EX | LOCK_NB) != 0) {
            if (fd_ >= 0) ::close(fd_);
            fd_ = -1;
            throw ConfigError("Backup queue already has a writer");
        }
#endif
    }
    ~WriterLock() {
#ifdef _WIN32
        if (handle_ != INVALID_HANDLE_VALUE) CloseHandle(handle_);
#else
        if (fd_ >= 0) ::close(fd_);
#endif
    }
private:
#ifdef _WIN32
    HANDLE handle_{INVALID_HANDLE_VALUE};
#else
    int fd_{-1};
#endif
};

Json validate_event(const Config& c, const Json& input) {
    if (!input.is_object()) throw ConfigError("Invalid asynchronous backup event");
    const std::set<std::string> kinds{"object", "head", "chunk", "stripe"};
    if (!kinds.count(input.at("kind").get<std::string>()) ||
        input.at("dataset").get<std::string>() != hex_encode(c.dataset_id) ||
        !input.at("version").is_number_integer() ||
        (input.at("version").is_number_unsigned() ? input.at("version").get<std::uint64_t>() == 0 :
                                                   input.at("version").get<std::int64_t>() <= 0) ||
        !input.at("metadata").is_object()) throw ConfigError("Invalid asynchronous backup event");
    auto key = input.at("key").get<std::string>();
    if (key.empty() || key.size() > 192 || key.find_first_not_of(
        "0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ:_-.") != std::string::npos)
        throw ConfigError("Invalid asynchronous backup key");
    if (input.at("kind") == "object") {
        auto value = base64_decode(input.at("value_b64").get<std::string>());
        if (key.size() != 64 || value.size() > c.objects.max_value_bytes)
            throw ConfigError("Invalid asynchronous backup object");
        if (hex_decode(key).size() != 32) throw ConfigError("Invalid object digest");
    } else if (input.contains("value_b64")) throw ConfigError("Only object backups contain values");
    Json output = input;
    output.erase("revision");
    return output;
}
} // namespace

struct AsyncPersistence::Impl {
    Config config;
    std::filesystem::path directory, journal_path, cursor_path;
    std::unique_ptr<WriterLock> writer;
    std::ofstream journal;
    mutable std::mutex mutex;
    std::condition_variable changed;
    std::thread worker;
    bool stopping{false};
    std::uint64_t offset{}, end{}, queued{}, revision{};

    Impl(const Config& c, const std::string& space) : config(c) {
        if (space.empty() || space.find_first_not_of("0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ_-.") != std::string::npos)
            throw ConfigError("Invalid backup queue namespace");
        directory = c.project_root / "runtime" / "persistence" / hex_encode(c.dataset_id) / space;
        std::filesystem::create_directories(directory);
        writer = std::make_unique<WriterLock>(directory / "writer.lock");
        journal_path = directory / "outbox.jsonl";
        cursor_path = directory / "cursor.json";
        if (std::filesystem::exists(cursor_path)) {
            try {
                std::ifstream in(cursor_path);
                Json saved; in >> saved;
                offset = saved.at("offset").get<std::uint64_t>();
                revision = saved.at("revision").get<std::uint64_t>();
            } catch (const std::exception&) {
                // Replaying acknowledged entries is safe; no uncommitted value is discarded.
                offset = 0;
            }
        }
        if (std::filesystem::exists(journal_path)) {
            end = std::filesystem::file_size(journal_path);
            if (offset > end) offset = 0;
            std::ifstream in(journal_path, std::ios::binary);
            in.seekg(static_cast<std::streamoff>(offset));
            std::string line;
            std::uint64_t complete_end = offset;
            while (std::getline(in, line)) {
                if (in.eof()) break; // Discard an incomplete final append from a terminated process.
                try {
                    auto event = Json::parse(line);
                    revision = std::max(revision, event.at("revision").get<std::uint64_t>());
                    ++queued;
                    complete_end += static_cast<std::uint64_t>(line.size()) + 1;
                } catch (const std::exception&) {
                    throw ConfigError("Corrupt asynchronous backup queue");
                }
            }
            if (complete_end != end) {
                std::filesystem::resize_file(journal_path, complete_end);
                end = complete_end;
            }
        }
        journal.open(journal_path, std::ios::binary | std::ios::app);
        if (!journal) throw ConfigError("Cannot open asynchronous backup queue");
        worker = std::thread([this] { run(); });
    }

    ~Impl() {
        {
            std::lock_guard<std::mutex> lock(mutex);
            stopping = true;
        }
        changed.notify_all();
        if (worker.joinable()) worker.join();
    }

    void save_cursor() {
        const auto temporary = directory / "cursor.tmp";
        {
            std::ofstream out(temporary, std::ios::binary | std::ios::trunc);
            out << Json{{"offset", offset}, {"revision", revision}}.dump();
            out.flush();
            if (!out) throw ConfigError("Cannot save asynchronous backup cursor");
        }
        // Missing cursor after a crash causes safe idempotent replay.
        std::error_code error;
        std::filesystem::remove(cursor_path, error);
        std::filesystem::rename(temporary, cursor_path);
    }

    void compact_if_empty() {
        if (queued || end < 4 * 1024 * 1024) return;
        // Resetting the cursor first can only replay acknowledged records if
        // terminated here. Truncating first could lose a subsequent append.
        offset = 0;
        save_cursor();
        journal.close();
        { std::ofstream empty(journal_path, std::ios::binary | std::ios::trunc); }
        journal.open(journal_path, std::ios::binary | std::ios::app);
        if (!journal) throw ConfigError("Cannot compact asynchronous backup queue");
        end = 0;
    }

    void run() {
        std::unique_ptr<BackupBackend> backend;
        for (;;) {
            Json event;
            std::uint64_t next{};
            {
                std::unique_lock<std::mutex> lock(mutex);
                changed.wait(lock, [&] { return stopping || queued; });
                if (stopping) return;
                std::ifstream in(journal_path, std::ios::binary);
                in.seekg(static_cast<std::streamoff>(offset));
                std::string line;
                if (!std::getline(in, line)) return;
                try { event = Json::parse(line); }
                catch (...) { return; }
                next = offset + static_cast<std::uint64_t>(line.size()) + 1;
            }
            bool committed = false;
            try {
#ifdef HRKV_HAVE_MYSQL
                if (!backend) backend = make_mysql_backup(config);
                committed = backend->store(event);
#endif
            } catch (const std::exception&) { backend.reset(); }
            std::unique_lock<std::mutex> lock(mutex);
            if (committed) {
                offset = next;
                --queued;
                try { save_cursor(); compact_if_empty(); }
                catch (...) { stopping = true; }
                changed.notify_all();
            } else {
                backend.reset();
                changed.wait_for(lock, std::chrono::milliseconds(250), [&] { return stopping; });
            }
            if (stopping) return;
        }
    }
};

AsyncPersistence::AsyncPersistence(const Config& c, const std::string& space)
    : impl_(std::make_unique<Impl>(c, space)) {}
AsyncPersistence::~AsyncPersistence() = default;

void AsyncPersistence::enqueue(const Json& input) {
    auto event = validate_event(impl_->config, input);
    std::lock_guard<std::mutex> lock(impl_->mutex);
    if (impl_->stopping) throw ConfigError("Asynchronous backup queue is stopped");
    impl_->revision = std::max(clock_revision(), impl_->revision + 1);
    event["revision"] = impl_->revision;
    const auto line = event.dump() + '\n';
    impl_->journal.write(line.data(), static_cast<std::streamsize>(line.size()));
    impl_->journal.flush();
    if (!impl_->journal) throw ConfigError("Cannot append asynchronous backup queue");
    impl_->end += static_cast<std::uint64_t>(line.size());
    ++impl_->queued;
    impl_->changed.notify_all();
}

CacheRead AsyncPersistence::fetch_value(const ObjectIndex& index, Deadline deadline) {
    return read_backup(impl_->config, index, deadline);
}

CacheRead AsyncPersistence::read_backup(const Config& config, const ObjectIndex& index, Deadline deadline) {
    if (index.identity.dataset_id != config.dataset_id || std::chrono::steady_clock::now() >= deadline)
        return {CacheResult::Unavailable, {}, 0};
#ifdef HRKV_HAVE_MYSQL
    try { return fetch_mysql_backup(config, index, deadline); }
    catch (const std::exception&) { return {CacheResult::Unavailable, {}, 0}; }
#else
    return {CacheResult::Unavailable, {}, 0};
#endif
}

std::uint64_t AsyncPersistence::pending() const {
    std::lock_guard<std::mutex> lock(impl_->mutex);
    return impl_->queued;
}

bool AsyncPersistence::flush(Deadline deadline) {
    std::unique_lock<std::mutex> lock(impl_->mutex);
    impl_->changed.notify_all();
    impl_->changed.wait_until(lock, deadline, [&] { return impl_->stopping || impl_->queued == 0; });
    return impl_->queued == 0;
}

void AsyncPersistence::initialize_schema(const Config& config) {
#ifdef HRKV_HAVE_MYSQL
    initialize_mysql_backup(config);
#else
    (void)config;
    throw ConfigError("MySQL backup support was not built");
#endif
}
bool AsyncPersistence::check_database(const Config& config) {
#ifdef HRKV_HAVE_MYSQL
    try { return check_mysql_backup(config); } catch (...) { return false; }
#else
    (void)config;
    return false;
#endif
}
} // namespace hrkv
