#include "hrkv/config.hpp"
#include "hrkv/hash.hpp"
#include "hrkv/hash_ring.hpp"

#include <nlohmann/json.hpp>

#include <filesystem>
#include <iomanip>
#include <iostream>
#include <map>
#include <set>
#include <sstream>

namespace {

using namespace hrkv;
using Json = nlohmann::json;

std::string position_hex(std::uint64_t value) {
    std::ostringstream out;
    out << std::hex << std::setfill('0') << std::setw(16) << value;
    return out.str();
}

void usage() {
    std::cout << "Usage: hrkv-inspect <check-config|route|export-ring> [options]\n"
              << "  --config PATH          default: configs/local.json\n"
              << "  --project-root PATH    default: current directory\n"
              << "  --require-credentials  check environment variables; no DB connection\n"
              << "  route: --table TEXT | --table-hex HEX\n"
              << "         --key TEXT   | --key-hex HEX\n"
              << "Output is JSON. This program does not store objects.\n";
}

Bytes identity_argument(const std::map<std::string, std::string>& options,
                        const std::string& plain, const std::string& binary) {
    const bool has_plain = options.count(plain);
    const bool has_binary = options.count(binary);
    if (has_plain == has_binary) throw std::invalid_argument("provide exactly one of " + plain + " or " + binary);
    if (has_binary) return hex_decode(options.at(binary));
    const auto& value = options.at(plain);
    return Bytes(value.begin(), value.end());
}

}  // namespace

int main(int argc, char** argv) {
    try {
        if (argc < 2) { usage(); return 2; }
        const std::string command(argv[1]);
        if (command == "--help") { usage(); return 0; }
        if (command != "check-config" && command != "route" && command != "export-ring") {
            throw std::invalid_argument("unknown command");
        }
        std::set<std::string> allowed = {"--config", "--project-root", "--require-credentials"};
        if (command == "route") {
            allowed.insert({"--table", "--table-hex", "--key", "--key-hex"});
        }
        std::map<std::string, std::string> options;
        for (int i = 2; i < argc; ++i) {
            std::string name(argv[i]);
            if (!allowed.count(name)) throw std::invalid_argument("unknown option");
            if (options.count(name)) throw std::invalid_argument("duplicate option: " + name);
            if (name == "--require-credentials") { options.emplace(name, ""); continue; }
            if (++i == argc) throw std::invalid_argument("option requires a value: " + name);
            options.emplace(name, argv[i]);
        }
        const auto root = options.count("--project-root") ? std::filesystem::path(options.at("--project-root"))
                                                        : std::filesystem::current_path();
        const auto path = options.count("--config") ? options.at("--config") : "configs/local.json";
        const auto config = load_config(path, root);
        bool credentials_checked = false;
        if (options.count("--require-credentials")) {
            const auto credentials = load_mysql_credentials(config.mysql);
            credentials_checked = !credentials.username.empty() && !credentials.password.empty();
        }
        const ConsistentHashRing ring(config.ring, config.nodes);
        Json result = {{"status", "OK"}, {"dataset_id", hex_encode(config.dataset_id)},
            {"ring_epoch", ring.epoch()}, {"topology_sha256", hex_encode(ring.topology_digest())}};
        if (command == "check-config") {
            std::size_t active = 0;
            for (const auto& node : config.nodes) if (node.role == NodeRole::Active) ++active;
            result["active_nodes"] = active;
            result["spare_nodes"] = config.nodes.size() - active;
            result["token_count"] = ring.tokens().size();
            result["credentials_checked"] = credentials_checked;
            result["resolved_config"] = Json::parse(config.sanitized_json);
        } else if (command == "export-ring") {
            result["topology"] = Json::parse(ring.topology_json());
            result["tokens"] = Json::array();
            for (const auto& token : ring.tokens()) {
                result["tokens"].push_back({{"position_hex", position_hex(token.position)},
                    {"node_id", token.node_id}, {"vnode_index", token.vnode_index}});
            }
        } else {
            const auto table = identity_argument(options, "--table", "--table-hex");
            const auto key = identity_argument(options, "--key", "--key-hex");
            if (table.empty() || table.size() > config.objects.max_table_bytes
                || key.empty() || key.size() > config.objects.max_key_bytes) {
                throw std::invalid_argument("table or key length is outside configured limits");
            }
            const auto digest = object_key_digest(table, key);
            result["table_hex"] = hex_encode(table);
            result["key_hex"] = hex_encode(key);
            result["key_digest"] = hex_encode(digest);
            result["key_position_hex"] = position_hex(ring.key_position(digest));
            result["home_node_id"] = ring.owner(digest);
            result["internal_key"] = object_item_key(config.dataset_id, digest, 1);
        }
        std::cout << result.dump(-1, ' ', true) << '\n';
        return 0;
    } catch (const ConfigError& error) {
        std::cerr << Json({{"status", "INVALID_CONFIG"}, {"message", error.what()}}).dump(-1, ' ', true) << '\n';
        return 2;
    } catch (const std::invalid_argument& error) {
        std::cerr << Json({{"status", "INVALID_ARGUMENT"}, {"message", error.what()}}).dump(-1, ' ', true) << '\n';
        return 2;
    } catch (const std::exception&) {
        std::cerr << "{\"status\":\"INTERNAL_ERROR\",\"message\":\"inspection failed\"}\n";
        return 1;
    }
}
