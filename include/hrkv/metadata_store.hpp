#pragma once
#include "hrkv/config.hpp"
#include "hrkv/encoding.hpp"
#include <nlohmann/json.hpp>
#include <memory>

namespace hrkv {
struct MetadataSnapshot {
    DirectoryLoad directory{Status::Ok,{}};
    GroupingLoad grouping{Status::Ok,{}};
    EncodingLoad encoding{Status::Ok,{}};
    ObjectHeadsLoad heads{Status::Ok,{}};
};
std::filesystem::path local_metadata_path(const Config&);
MetadataSnapshot load_local_metadata(const Config&);
nlohmann::json object_metadata_json(const ObjectIndex&);
nlohmann::json head_metadata_json(const ObjectHead&);
nlohmann::json chunk_metadata_json(const GroupedChunk&,bool include_members=true);
nlohmann::json stripe_metadata_json(const EncodingStripe&);

// One writer per dataset. Records contain metadata only, never value payloads.
class LocalMetadataJournal {
public:
    explicit LocalMetadataJournal(const Config&);
    ~LocalMetadataJournal();
    void append(const nlohmann::json&);
    LocalMetadataJournal(const LocalMetadataJournal&)=delete;
    LocalMetadataJournal& operator=(const LocalMetadataJournal&)=delete;
private:
    struct Impl;
    std::unique_ptr<Impl> impl_;
};
}
