// Included inside repair_cli.cpp's private namespace.
Json call_registered_pipeline(Json& job,const rpc::Settings& settings,const rpc::Endpoint& endpoint,
    Deadline deadline,rpc::WireMetrics& wire,Json& evidence) {
    const auto full_job=job;
    rpc::MembershipPreparation preparation;
    evidence={{"events",Json::array()},{"full_job_retries",0}};
    const auto account=[&] {
        evidence["events"]=preparation.events;
        evidence["preparation_ns"]=preparation.elapsed_ns;
        evidence["rpc_sent_bytes"]=preparation.sent;
        evidence["rpc_received_bytes"]=preparation.received;
        evidence["hits"]=preparation.hits;
        evidence["registered"]=preparation.registered;
        evidence["capacity_rejected"]=preparation.capacity_rejected;
        evidence["total_control_rpc_sent_bytes"]=preparation.sent+wire.sent+
            evidence.value("retry_rpc_sent_bytes",std::uint64_t(0));
        evidence["total_control_rpc_received_bytes"]=preparation.received+wire.received+
            evidence.value("retry_rpc_received_bytes",std::uint64_t(0));
    };
    const auto refresh_budget=[&] {
        const auto remaining=std::chrono::duration_cast<std::chrono::milliseconds>(deadline-std::chrono::steady_clock::now()).count();
        if(remaining<=0) throw std::runtime_error("Membership repair timeout");
        job["budget_ms"]=static_cast<std::uint64_t>(remaining);
        const auto descriptor_budget=std::min<std::uint64_t>(remaining,settings.rpc_timeout_ms);
        const auto refresh_descriptor=[&](Json& descriptor) {
            const auto& original=descriptor.at("budget_ms");
            if(!original.is_number_integer() || original<=0 || original>max_repair_budget_ms)
                throw ConfigError("Membership descriptor budget invalid");
            descriptor["budget_ms"]=std::min(original.get<std::uint64_t>(),descriptor_budget);
        };
        refresh_descriptor(job.at("target"));
        if(job.contains("helpers")) for(auto& helper:job.at("helpers")) refresh_descriptor(helper);
        if(job.contains("branches")) for(auto& branch:job.at("branches"))
            for(auto& helper:branch.at("helpers")) refresh_descriptor(helper);
    };
    try {
        rpc::prepare_memberships(full_job,settings,deadline,preparation);
        account();
        job=std::move(preparation.job);
        if(rpc::plan_digest(job)!=rpc::plan_digest(full_job)) throw ConfigError("Membership plan fingerprint");
        refresh_budget();
        const auto attempt_started=rpc::now_ns();
        try {
            auto reply=rpc::call(endpoint,job,deadline,wire);
            account();
            return reply;
        } catch(const rpc::MissingMembers& error) {
            if(wire.set_complete_received_ns) throw;
            evidence["full_job_retries"]=1;
            evidence["retry_rpc_sent_bytes"]=wire.sent;
            evidence["retry_rpc_received_bytes"]=wire.received;
            evidence["missing_reference"]={{"request",job},{"error",error.what()},
                {"started_ns",attempt_started},{"completed_ns",rpc::now_ns()},
                {"request_frame",rpc::frame_json(wire.sent_frame)},{"response_frame",rpc::frame_json(wire.received_frame)}};
            wire=rpc::WireMetrics{};
            job=full_job;
            refresh_budget();
            auto reply=rpc::call(endpoint,job,deadline,wire);
            account();
            return reply;
        }
    } catch(...) {
        account();
        throw;
    }
}
