#include "hrkv/persistence.hpp"
#include <iostream>
#include <set>

using namespace hrkv;
int main(int argc, char** argv) {
    try {
        if (argc < 2) throw ConfigError("Usage: hrkv-db <init-backup|check|flush> [--config PATH] [--project-root PATH] [--queue NAME]");
        const std::string command = argv[1];
        std::filesystem::path root = std::filesystem::current_path(), path = "configs/local.json";
        std::string queue_namespace = "coordinator";
        std::set<std::string> seen;
        for (int i = 2; i < argc; i += 2) {
            if (i + 1 >= argc || !seen.insert(argv[i]).second) throw ConfigError("Missing or duplicate option");
            const std::string name = argv[i];
            if (name == "--config") path = argv[i + 1];
            else if (name == "--project-root") root = argv[i + 1];
            else if (name == "--queue" && command == "flush") queue_namespace = argv[i + 1];
            else throw ConfigError("Unknown database option");
        }
        const auto config = load_config(path, root);
        if (command == "init-backup" || command == "init-schema") {
            AsyncPersistence::initialize_schema(config);
            std::cout << nlohmann::json{{"status", "OK"}, {"tables", 2}}.dump() << '\n';
        } else if (command == "check") {
            const auto connected = AsyncPersistence::check_database(config);
            std::cout << nlohmann::json{{"status", connected ? "OK" : "BACKEND_UNAVAILABLE"},
                {"role", "asynchronous_backup"}}.dump() << '\n';
            return connected ? 0 : 1;
        } else if (command == "flush") {
            AsyncPersistence persistence(config, queue_namespace);
            const auto completed = persistence.flush(std::chrono::steady_clock::now() +
                std::chrono::milliseconds(config.proxy.request_timeout_ms));
            std::cout << nlohmann::json{{"status", completed ? "OK" : "PENDING"},
                {"pending", persistence.pending()}}.dump() << '\n';
            return completed ? 0 : 1;
        } else throw ConfigError("Unknown database command");
        return 0;
    } catch (const std::exception& error) {
        std::cerr << nlohmann::json{{"status", "ERROR"}, {"error", error.what()}}.dump() << '\n';
        return 1;
    }
}
