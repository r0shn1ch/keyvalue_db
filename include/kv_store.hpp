#pragma once
#include <chrono>
#include <optional>
#include <string>
#include <vector>
#include <utility>
#include <cstdint>

namespace vk {

using SteadyClock = std::chrono::steady_clock;
using TimePoint = SteadyClock::time_point;

struct KVOptions {
    std::string wal_path{};
    bool background_cleaner = false;
    uint32_t cleaner_interval_seconds = 1;
};

class KVStore {
public:
    explicit KVStore(KVOptions opts = {});
    ~KVStore();

    KVStore(const KVStore&) = delete;
    KVStore& operator=(const KVStore&) = delete;

    uint64_t set(std::string key, std::string value, uint32_t ttlSeconds = 0);

    std::optional<std::string> get(const std::string& key);

    bool remove(const std::string& key);
    std::vector<std::pair<std::string, std::string>> getManySorted(const std::string& startKey, size_t count);

    std::optional<std::pair<std::string, std::string>> removeOneExpiredEntry();
    size_t size();

    void flush();

private:
    struct Impl;
    Impl* pimpl_;
};

}
