#pragma once
#include "hrkv/hash.hpp"
#include <cstddef>
#include <cstdint>
#include <map>
#include <memory>
#include <mutex>
#include <string>
#include <utility>
#include <vector>

namespace hrkv::worker_rpc {
struct MembershipMember {
    Digest key{},value_digest{};
    std::uint64_t offset{},length{};
};
class MembershipCache {
public:
    struct Entry {
        std::vector<MembershipMember> extents;
        bool interval{};
    };
    explicit MembershipCache(std::size_t limit=64U*1024U*1024U):limit_(limit) {}
    std::shared_ptr<const Entry> get(const std::string& key) const {
        std::lock_guard<std::mutex> lock(mutex_);
        const auto found=entries_.find(key);
        return found==entries_.end()?nullptr:found->second;
    }
    bool admit(const std::string& key,std::vector<MembershipMember> extents,bool interval) {
        std::lock_guard<std::mutex> lock(mutex_);
        if(entries_.count(key)) return true;
        auto entry=std::make_shared<const Entry>(Entry{std::move(extents),interval});
        const auto bytes=entry->extents.capacity()*sizeof(MembershipMember)+key.size()+256;
        if(bytes>limit_-bytes_) return false;
        entries_.emplace(key,std::move(entry));
        bytes_+=bytes;
        return true;
    }
    std::size_t bytes() const {
        std::lock_guard<std::mutex> lock(mutex_);
        return bytes_;
    }
private:
    const std::size_t limit_;
    std::size_t bytes_{};
    mutable std::mutex mutex_;
    std::map<std::string,std::shared_ptr<const Entry>> entries_;
};
}
