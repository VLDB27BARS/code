#include "backup_backend.hpp"
#include "hrkv/base64.hpp"
#include "hrkv/hash.hpp"

#include <mysql.h>
#include <algorithm>
#include <fstream>
#include <sstream>
#include <stdexcept>
#include <mutex>

namespace hrkv {
namespace {
using Json = nlohmann::json;

class Connection {
public:
    explicit Connection(const Config& c) {
        static std::once_flag library;
        std::call_once(library, [] {
            if (mysql_library_init(0, nullptr, nullptr)) throw ConfigError("Cannot initialize MySQL backup client");
        });
        const auto credentials = load_mysql_credentials(c.mysql);
        connection_ = mysql_init(nullptr);
        if (!connection_) throw ConfigError("Cannot initialize MySQL backup connection");
        const auto seconds = [](std::uint32_t ms) { return std::max(1u, (ms + 999) / 1000); };
        auto connect_timeout = seconds(c.mysql.connect_timeout_ms);
        auto operation_timeout = seconds(c.mysql.operation_timeout_ms);
        mysql_options(connection_, MYSQL_OPT_CONNECT_TIMEOUT, &connect_timeout);
        mysql_options(connection_, MYSQL_OPT_READ_TIMEOUT, &operation_timeout);
        mysql_options(connection_, MYSQL_OPT_WRITE_TIMEOUT, &operation_timeout);
        mysql_options(connection_, MYSQL_SET_CHARSET_NAME, "utf8mb4");
        if (!mysql_real_connect(connection_, c.mysql.host.c_str(), credentials.username.c_str(),
                credentials.password.c_str(), c.mysql.database.c_str(), c.mysql.port, nullptr, 0)) {
            mysql_close(connection_); connection_ = nullptr;
            throw ConfigError("MySQL backup connection unavailable");
        }
        try { execute("SET SESSION sql_mode='STRICT_ALL_TABLES'"); }
        catch (...) { mysql_close(connection_); connection_ = nullptr; throw; }
    }
    ~Connection() { if (connection_) mysql_close(connection_); }
    Connection(const Connection&) = delete;
    Connection& operator=(const Connection&) = delete;
    void execute(const std::string& sql) {
        if (mysql_real_query(connection_, sql.data(), static_cast<unsigned long>(sql.size())))
            throw ConfigError("MySQL backup operation failed");
    }
    MYSQL_RES* result() {
        auto result = mysql_store_result(connection_);
        if (!result) throw ConfigError("MySQL backup result unavailable");
        return result;
    }
private:
    MYSQL* connection_{};
};

std::string text_hex(const std::string& value) { return hex_encode(Bytes(value.begin(), value.end())); }
std::string binary(const std::string& hex) { return "X'" + hex + "'"; }
std::string text(const std::string& value) { return "CONVERT(" + binary(text_hex(value)) + " USING utf8mb4)"; }

class MysqlBackup final : public BackupBackend {
public:
    explicit MysqlBackup(const Config& config) : connection_(config) {}
    bool store(const Json& event) override {
        const auto dataset = binary(event.at("dataset").get<std::string>());
        const auto key = event.at("key").get<std::string>();
        const auto kind = event.at("kind").get<std::string>();
        const auto version = std::to_string(event.at("version").get<std::uint64_t>());
        const auto metadata_key = kind == "object" ? key + ":v" + version : key;
        const auto revision = std::to_string(event.at("revision").get<std::uint64_t>());
        connection_.execute("START TRANSACTION");
        try {
            if (kind == "object") {
                const auto value = base64_decode(event.at("value_b64").get<std::string>());
                const auto digest = hex_encode(sha256(value));
                // Physical versions are immutable. A retry with conflicting bytes
                // fails rather than silently replacing a retained coded value.
                connection_.execute("INSERT INTO hrkv_backup_values(dataset_id,key_digest,object_version,value_sha256,value_payload) VALUES(" +
                    dataset + "," + binary(key) + "," + version + "," + binary(digest) + "," + binary(hex_encode(value)) +
                    ") ON DUPLICATE KEY UPDATE value_sha256=IF(value_sha256=VALUES(value_sha256),value_sha256,NULL)");
            }
            connection_.execute("INSERT INTO hrkv_backup_metadata(dataset_id,kind,item_key,object_version,revision,metadata) VALUES(" +
                dataset + "," + text(kind) + "," + text(metadata_key) + "," + version + "," + revision + "," +
                text(event.at("metadata").dump()) + ") ON DUPLICATE KEY UPDATE "
                "metadata=IF(revision<=VALUES(revision),VALUES(metadata),metadata),"
                "object_version=IF(revision<=VALUES(revision),VALUES(object_version),object_version),"
                "revision=GREATEST(revision,VALUES(revision))");
            connection_.execute("COMMIT");
        } catch (...) {
            try { connection_.execute("ROLLBACK"); } catch (...) {}
            throw;
        }
        return true;
    }
private:
    Connection connection_;
};
} // namespace

std::unique_ptr<BackupBackend> make_mysql_backup(const Config& config) {
    return std::make_unique<MysqlBackup>(config);
}

CacheRead fetch_mysql_backup(const Config& config, const ObjectIndex& index, Deadline deadline) {
    if (std::chrono::steady_clock::now() >= deadline) return {CacheResult::Unavailable, {}, 0};
    Connection connection(config);
    connection.execute("SELECT value_payload,value_sha256 FROM hrkv_backup_values WHERE dataset_id=" +
        binary(hex_encode(index.identity.dataset_id)) + " AND key_digest=" + binary(hex_encode(index.key_digest)) +
        " AND object_version=" + std::to_string(index.object_version));
    std::unique_ptr<MYSQL_RES, decltype(&mysql_free_result)> result(connection.result(), mysql_free_result);
    auto row = mysql_fetch_row(result.get());
    if (!row) return {CacheResult::Miss, {}, 0};
    if (!row[0] || !row[1]) return {CacheResult::ProtocolError, {}, 0};
    const auto lengths = mysql_fetch_lengths(result.get());
    if (!lengths) return {CacheResult::ProtocolError, {}, 0};
    Bytes value(row[0], row[0] + lengths[0]);
    if (value.size() != index.value_length_bytes || sha256(value) != index.value_digest)
        return {CacheResult::ProtocolError, {}, 0};
    const Bytes saved_digest(row[1], row[1] + lengths[1]);
    if (saved_digest != Bytes(index.value_digest.begin(), index.value_digest.end()))
        return {CacheResult::ProtocolError, {}, 0};
    if (std::chrono::steady_clock::now() >= deadline) return {CacheResult::Unavailable, {}, 0};
    auto bytes = static_cast<std::uint64_t>(value.size());
    return {CacheResult::Hit, std::move(value), bytes};
}

void initialize_mysql_backup(const Config& config) {
    Connection connection(config);
    std::ifstream file(config.project_root / "schema" / "001-backup.sql");
    if (!file) throw ConfigError("MySQL backup schema file missing");
    const std::string ddl((std::istreambuf_iterator<char>(file)), std::istreambuf_iterator<char>());
    std::istringstream statements(ddl);
    std::string statement;
    while (std::getline(statements, statement, ';'))
        if (statement.find_first_not_of(" \r\n\t") != std::string::npos) connection.execute(statement);
}

bool check_mysql_backup(const Config& config) {
    Connection connection(config);
    connection.execute("SELECT dataset_id,key_digest,object_version,value_sha256,value_payload FROM hrkv_backup_values LIMIT 0");
    std::unique_ptr<MYSQL_RES, decltype(&mysql_free_result)> values(connection.result(), mysql_free_result);
    connection.execute("SELECT dataset_id,kind,item_key,object_version,revision,metadata FROM hrkv_backup_metadata LIMIT 0");
    std::unique_ptr<MYSQL_RES, decltype(&mysql_free_result)> metadata(connection.result(), mysql_free_result);
    return true;
}
} // namespace hrkv
