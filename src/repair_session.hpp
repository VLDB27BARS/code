// Immutable metadata snapshot shared by all repairs in one coordinator session.
using Args = std::map<std::string, std::string>;
bool compact_output = true; // The coordinator processes repair jobs serially.

struct RepairSession {
    Config config;
    rpc::Settings settings;
    DirectoryLoad directory;
    GroupingLoad grouping;
    EncodingLoad encoding;
    std::map<Digest, const ObjectIndex*> objects;
    std::map<Id128, const ChunkIndex*> chunks;

    explicit RepairSession(const Args& args, Deadline)
        : config(load_config(args.at("--config"), args.at("--project-root"))),
          settings(rpc::load_settings(args.at("--workers"), config)) {
        for(const auto& node:config.nodes)
            if(node.host!="127.0.0.1") throw ConfigError("Single-machine repair requires loopback storage nodes");
        auto snapshot=load_local_metadata(config);
        directory=std::move(snapshot.directory); ok(directory.status, "DIRECTORY_INTEGRITY");
        grouping=std::move(snapshot.grouping); ok(grouping.status, "GROUPING_INTEGRITY");
        encoding=std::move(snapshot.encoding); ok(encoding.status, "ENCODING_INTEGRITY");
        for (const auto& object : directory.objects) objects.emplace(object.key_digest, &object);
        for (const auto& group : grouping.chunks) chunks.emplace(group.index.chunk_id, &group.index);
    }

    Deadline get_deadline(Deadline start) const {
        return start + std::chrono::milliseconds(settings.repair_timeout_ms);
    }
};
