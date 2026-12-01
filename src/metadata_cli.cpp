#include "hrkv/metadata_store.hpp"
#include "grouping_json.hpp"
#include "encoding_json.hpp"
#include <iostream>
#include <set>

using namespace hrkv;
using Json=nlohmann::json;

namespace {
Json object_json(const ObjectIndex& object) {
    return {{"dataset_id",hex_encode(object.identity.dataset_id)},
        {"table_hex",hex_encode(object.identity.table)},{"key_hex",hex_encode(object.identity.key)},
        {"key_digest",hex_encode(object.key_digest)},{"object_version",object.object_version},
        {"value_length_bytes",object.value_length_bytes},{"value_sha256",hex_encode(object.value_digest)},
        {"home_node_id",object.location.home_node},{"actual_node_id",object.location.actual_node},
        {"ring_epoch",object.location.ring_epoch},{"location_epoch",object.location.location_epoch},
        {"membership",membership_json(object.membership)}};
}
}

int main(int argc,char** argv) {
    try {
        if(argc<2) throw ConfigError("Usage: hrkv-metadata <directory|chunks|stripes> [--config PATH] [--project-root PATH]");
        const std::string command=argv[1];
        if(command!="directory" && command!="chunks" && command!="stripes") throw ConfigError("Unknown metadata command");
        std::filesystem::path root=std::filesystem::current_path(),path="configs/local.json";
        std::set<std::string> seen;
        for(int i=2;i<argc;i+=2) {
            const std::string option=argv[i];
            if(i+1>=argc || !seen.insert(option).second) throw ConfigError("Missing or duplicate option");
            if(option=="--config") path=argv[i+1];
            else if(option=="--project-root") root=argv[i+1];
            else throw ConfigError("Unknown metadata option");
        }
        const auto config=load_config(path,root);
        const auto snapshot=load_local_metadata(config);
        Json report;
        if(command=="directory") {
            Json objects=Json::array();
            for(const auto& object:snapshot.directory.objects) objects.push_back(object_json(object));
            report={{"status",status_name(snapshot.directory.status)},{"count",objects.size()},{"objects",std::move(objects)}};
        } else if(command=="chunks")
            report=grouping_json(config,snapshot.grouping,snapshot.directory.objects,snapshot.encoding);
        else report=encoding_json(config,snapshot.encoding);
        report["metadata_source"]="LOCAL";
        std::cout<<report.dump()<<'\n';
        return report.at("status")=="OK"?0:1;
    } catch(const std::exception& error) {
        std::cout<<Json{{"status","ERROR"},{"error",error.what()}}.dump()<<'\n';
        return 2;
    }
}
