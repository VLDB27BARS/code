#pragma once
#include "hrkv/persistence.hpp"

namespace hrkv {
class BackupBackend {
public:
    virtual ~BackupBackend() = default;
    virtual bool store(const nlohmann::json&) = 0;
};
std::unique_ptr<BackupBackend> make_mysql_backup(const Config&);
CacheRead fetch_mysql_backup(const Config&, const ObjectIndex&, Deadline);
void initialize_mysql_backup(const Config&);
bool check_mysql_backup(const Config&);
}
