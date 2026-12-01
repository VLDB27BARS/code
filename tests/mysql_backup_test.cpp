#include "../src/backup_backend.hpp"
#include "hrkv/base64.hpp"
#include "hrkv/hash.hpp"
#include <mysql.h>
#ifdef NDEBUG
#undef NDEBUG
#endif
#include <cassert>
#include <cstdlib>
#include <stdexcept>

namespace {
std::vector<std::string> queries;
std::string payload, digest;
std::string fail_query;
bool present = true;
char* fields[2]{};
unsigned long lengths[2]{};
std::string hex_text(const std::string& value) { return hrkv::hex_encode(hrkv::Bytes(value.begin(), value.end())); }
void env(const char* name, const char* value) {
#ifdef _WIN32
    _putenv_s(name, value);
#else
    setenv(name, value, 1);
#endif
}
}

extern "C" {
int mysql_library_init(int, char**, char**) { return 0; }
MYSQL* mysql_init(MYSQL*) { return new MYSQL; }
int mysql_options(MYSQL*, mysql_option, const void*) { return 0; }
MYSQL* mysql_real_connect(MYSQL* connection, const char*, const char*, const char*, const char*, unsigned int, const char*, unsigned long) {
    return connection;
}
void mysql_close(MYSQL* connection) { delete connection; }
int mysql_real_query(MYSQL*, const char* query, unsigned long size) {
    queries.emplace_back(query, size);
    return !fail_query.empty() && queries.back().find(fail_query) != std::string::npos ? 1 : 0;
}
MYSQL_RES* mysql_store_result(MYSQL*) { return new MYSQL_RES; }
void mysql_free_result(MYSQL_RES* result) { delete result; }
MYSQL_ROW mysql_fetch_row(MYSQL_RES*) {
    if (!present) return nullptr;
    fields[0] = payload.data(); fields[1] = digest.data();
    lengths[0] = static_cast<unsigned long>(payload.size());
    lengths[1] = static_cast<unsigned long>(digest.size());
    return fields;
}
unsigned long* mysql_fetch_lengths(MYSQL_RES*) { return lengths; }
}

int main() {
    using namespace hrkv;
    using Json = nlohmann::json;
    Config config;
    config.mysql.username_env = "HRKV_TEST_BACKUP_USER";
    config.mysql.password_env = "HRKV_TEST_BACKUP_PASSWORD";
    config.mysql.connect_timeout_ms = config.mysql.operation_timeout_ms = 100;
    env("HRKV_TEST_BACKUP_USER", "fixture");
    env("HRKV_TEST_BACKUP_PASSWORD", "fixture");
    config.dataset_id = parse_id128("0123456789abcdef0123456789abcdef");
    const Bytes value{0, 255, 65, 0, 97, 128, 254};
    const auto hash = sha256(value);
    payload.assign(reinterpret_cast<const char*>(value.data()), value.size());
    digest.assign(reinterpret_cast<const char*>(hash.data()), hash.size());
    ObjectIndex index;
    index.identity.dataset_id = config.dataset_id;
    index.key_digest = sha256("binary-key");
    index.object_version = 7;
    index.value_digest = hash;
    index.value_length_bytes = value.size();
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(30);
    const auto read = fetch_mysql_backup(config, index, deadline);
    assert(read.result == CacheResult::Hit && read.value == value);
    assert(queries.back().find("object_version=7") != std::string::npos);
    assert(queries.back().find(hex_encode(index.key_digest)) != std::string::npos);
    assert(queries.back().find("SELECT value_payload,value_sha256") == 0);
    digest[0] ^= 1;
    assert(fetch_mysql_backup(config, index, deadline).result == CacheResult::ProtocolError);
    digest[0] ^= 1;
    payload[1] ^= 1;
    assert(fetch_mysql_backup(config, index, deadline).result == CacheResult::ProtocolError);
    payload[1] ^= 1;
    present = false;
    assert(fetch_mysql_backup(config, index, deadline).result == CacheResult::Miss);
    present = true;

    auto backend = make_mysql_backup(config);
    Json object{{"kind", "object"}, {"dataset", hex_encode(config.dataset_id)},
        {"key", hex_encode(index.key_digest)}, {"version", 7}, {"revision", 11},
        {"metadata", {{"version", 7}}}, {"value_b64", base64_encode(value)}};
    queries.clear();
    assert(backend->store(object));
    assert(queries.size() == 4 && queries[0] == "START TRANSACTION" && queries.back() == "COMMIT");
    assert(queries[1].find("INSERT INTO hrkv_backup_values") == 0);
    assert(queries[1].find(hex_encode(value)) != std::string::npos);
    assert(queries[2].find(hex_text(hex_encode(index.key_digest) + ":v7")) != std::string::npos);

    auto deletion = object;
    deletion["kind"] = "head";
    deletion["revision"] = 12;
    deletion["metadata"]["deleted"] = true;
    deletion.erase("value_b64");
    queries.clear();
    assert(backend->store(deletion));
    assert(queries.size() == 3);
    assert(queries[1].find("INSERT INTO hrkv_backup_metadata") == 0);
    for (const auto& query : queries) assert(query.find("hrkv_backup_values") == std::string::npos);

    fail_query = "INSERT INTO hrkv_backup_metadata";
    queries.clear();
    bool failed = false;
    try { backend->store(object); } catch (const ConfigError&) { failed = true; }
    assert(failed && queries.back() == "ROLLBACK");
    return 0;
}
