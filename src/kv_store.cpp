#include "../include/kv_store.hpp"

#include <map>
#include <set>
#include <mutex>
#include <shared_mutex>
#include <fstream>
#include <thread>
#include <atomic>
#include <cstring>
#include <iostream>

namespace vk {

struct KVStore::Impl {
    struct Entry {
        std::string value;
        std::optional<TimePoint> expiry;
        uint64_t seq = 0;
    };

    struct ExpiryItem {
        TimePoint when;
        uint64_t seq;
        std::string key;

        bool operator<(ExpiryItem const& o) const noexcept {
            if (when != o.when) return when < o.when;
            if (seq != o.seq) return seq < o.seq;
            return key < o.key;
        }
    };

    std::map<std::string, Entry> store;
    std::multiset<ExpiryItem> expiryIndex;
    uint64_t seqCounter = 1;

    mutable std::shared_mutex rwmutex;

    std::string wal_path;
    std::ofstream wal_out;

    bool background_cleaner = false;
    uint32_t cleaner_interval_seconds = 1;
    std::thread cleaner_thread;
    std::atomic_bool stop_cleaner{false};

    Impl(KVOptions const& opts) {
        wal_path = opts.wal_path;
        background_cleaner = opts.background_cleaner;
        cleaner_interval_seconds = opts.cleaner_interval_seconds;
        if (!wal_path.empty()) {
            wal_out.open(wal_path, std::ios::binary | std::ios::app);
            if (!wal_out.is_open()) {
                throw std::runtime_error("Cannot open WAL: " + wal_path);
            }
        }
    }

    ~Impl() {
        if (wal_out.is_open()) wal_out.close();
    }

    void wal_append_set(uint64_t seq, std::optional<TimePoint> expiry, std::string_view key, std::string_view val) {
        if (!wal_out.is_open()) return;
        uint8_t op = 1;
        int64_t expiry_ms = 0;
        if (expiry) {
            auto ms = std::chrono::duration_cast<std::chrono::milliseconds>(expiry->time_since_epoch()).count();
            expiry_ms = static_cast<int64_t>(ms);
        }
        uint64_t seq_le = seq;
        uint32_t key_len = static_cast<uint32_t>(key.size());
        uint32_t val_len = static_cast<uint32_t>(val.size());
        wal_out.write(reinterpret_cast<char*>(&op), sizeof(op));
        wal_out.write(reinterpret_cast<char*>(&seq_le), sizeof(seq_le));
        wal_out.write(reinterpret_cast<char*>(&expiry_ms), sizeof(expiry_ms));
        wal_out.write(reinterpret_cast<char*>(&key_len), sizeof(key_len));
        wal_out.write(reinterpret_cast<char*>(&val_len), sizeof(val_len));
        wal_out.write(key.data(), key_len);
        wal_out.write(val.data(), val_len);
        wal_out.flush();
    }

    void wal_append_del(uint64_t seq, std::string_view key) {
        if (!wal_out.is_open()) return;
        uint8_t op = 2;
        int64_t expiry_ms = 0;
        uint64_t seq_le = seq;
        uint32_t key_len = static_cast<uint32_t>(key.size());
        uint32_t val_len = 0;
        wal_out.write(reinterpret_cast<char*>(&op), sizeof(op));
        wal_out.write(reinterpret_cast<char*>(&seq_le), sizeof(seq_le));
        wal_out.write(reinterpret_cast<char*>(&expiry_ms), sizeof(expiry_ms));
        wal_out.write(reinterpret_cast<char*>(&key_len), sizeof(key_len));
        wal_out.write(reinterpret_cast<char*>(&val_len), sizeof(val_len));
        wal_out.write(key.data(), key_len);
        wal_out.flush();
    }

    void load_wal_on_start() {
        if (wal_path.empty()) return;
        std::ifstream in(wal_path, std::ios::binary);
        if (!in.is_open()) return;
        while (true) {
            uint8_t op;
            if (!in.read(reinterpret_cast<char*>(&op), sizeof(op))) break;
            uint64_t seq;
            int64_t expiry_ms;
            uint32_t key_len, val_len;
            if (!in.read(reinterpret_cast<char*>(&seq), sizeof(seq))) break;
            if (!in.read(reinterpret_cast<char*>(&expiry_ms), sizeof(expiry_ms))) break;
            if (!in.read(reinterpret_cast<char*>(&key_len), sizeof(key_len))) break;
            if (!in.read(reinterpret_cast<char*>(&val_len), sizeof(val_len))) break;
            std::string key(key_len, '\0');
            if (key_len) in.read(&key[0], key_len);
            std::string val(val_len, '\0');
            if (val_len) in.read(&val[0], val_len);

            if (op == 1) {
                Entry e;
                e.value = std::move(val);
                if (expiry_ms != 0) {
                    TimePoint tp{std::chrono::milliseconds(expiry_ms)};
                    e.expiry = tp;
                } else {
                    e.expiry.reset();
                }
                e.seq = seq;
                store[std::move(key)] = std::move(e);
                if (store.rbegin()->second.expiry) {
                    ExpiryItem it { *store.rbegin()->second.expiry, seq, store.rbegin()->first };
                    expiryIndex.insert(std::move(it));
                }
                seqCounter = std::max(seqCounter, seq + 1);
            } else if (op == 2) {
                store.erase(key);
            } else {
                break;
            }
        }
    }

    size_t removeExpiredNow() {
        auto now = SteadyClock::now();
        size_t removed = 0;
        auto it = expiryIndex.begin();
        while (it != expiryIndex.end()) {
            if (it->when > now) break;
            auto cur = it++;
            auto sit = store.find(cur->key);
            if (sit != store.end() && sit->second.seq == cur->seq) {
                store.erase(sit);
                ++removed;
            }
            expiryIndex.erase(cur);
        }
        return removed;
    }
};

KVStore::KVStore(KVOptions opts) {
    pimpl_ = new Impl(opts);
    if (!pimpl_->wal_path.empty()) {
        pimpl_->load_wal_on_start();
    }
    if (pimpl_->background_cleaner) {
        pimpl_->stop_cleaner = false;
        pimpl_->cleaner_thread = std::thread([this]() {
            while (!pimpl_->stop_cleaner.load(std::memory_order_relaxed)) {
                {
                    std::unique_lock lock(pimpl_->rwmutex);
                    pimpl_->removeExpiredNow();
                }
                std::this_thread::sleep_for(std::chrono::seconds(pimpl_->cleaner_interval_seconds));
            }
        });
    }
}

KVStore::~KVStore() {
    if (pimpl_->background_cleaner) {
        pimpl_->stop_cleaner = true;
        if (pimpl_->cleaner_thread.joinable()) pimpl_->cleaner_thread.join();
    }
    if (pimpl_->wal_out.is_open()) pimpl_->wal_out.close();
    delete pimpl_;
}

uint64_t KVStore::set(std::string key, std::string value, uint32_t ttlSeconds) {
    auto now = SteadyClock::now();
    std::optional<TimePoint> expiry;
    if (ttlSeconds > 0) expiry = now + std::chrono::seconds(ttlSeconds);

    std::unique_lock lock(pimpl_->rwmutex);
    auto it = pimpl_->store.find(key);
    if (it != pimpl_->store.end()) {
        if (it->second.expiry) {
            auto range_begin = pimpl_->expiryIndex.begin();
            for (auto eit = pimpl_->expiryIndex.begin(); eit != pimpl_->expiryIndex.end(); ++eit) {
                if (eit->key == key && eit->seq == it->second.seq) {
                    pimpl_->expiryIndex.erase(eit);
                    break;
                }
            }
        }
    }

    uint64_t seq = pimpl_->seqCounter++;
    Impl::Entry entry;
    entry.value = std::move(value);
    entry.expiry = expiry;
    entry.seq = seq;
    pimpl_->store[std::move(key)] = std::move(entry);

    auto sit = pimpl_->store.find(pimpl_->store.rbegin()->first);
    for (auto mit = pimpl_->store.begin(); mit != pimpl_->store.end(); ++mit) {
        if (mit->second.seq == seq) {
            if (mit->second.expiry) {
                pimpl_->expiryIndex.insert( Impl::ExpiryItem{*mit->second.expiry, seq, mit->first} );
            }
            pimpl_->wal_append_set(seq, mit->second.expiry, mit->first, mit->second.value);
            break;
        }
    }
    return seq;
}

std::optional<std::string> KVStore::get(const std::string& key) {
    std::shared_lock lock(pimpl_->rwmutex);
    lock.unlock();
    {
        std::unique_lock ulock(pimpl_->rwmutex);
        pimpl_->removeExpiredNow();
    }
    std::shared_lock rlock(pimpl_->rwmutex);
    auto it = pimpl_->store.find(key);
    if (it == pimpl_->store.end()) return std::nullopt;
    return it->second.value;
}

bool KVStore::remove(const std::string& key) {
    std::unique_lock lock(pimpl_->rwmutex);
    auto it = pimpl_->store.find(key);
    if (it == pimpl_->store.end()) return false;
    if (it->second.expiry) {
        for (auto eit = pimpl_->expiryIndex.begin(); eit != pimpl_->expiryIndex.end(); ++eit) {
            if (eit->key == key && eit->seq == it->second.seq) {
                pimpl_->expiryIndex.erase(eit);
                break;
            }
        }
    }
    uint64_t seq = pimpl_->seqCounter++;
    pimpl_->store.erase(it);
    pimpl_->wal_append_del(seq, key);
    return true;
}

std::vector<std::pair<std::string, std::string>> KVStore::getManySorted(const std::string& startKey, size_t count) {
    std::vector<std::pair<std::string, std::string>> out;
    std::unique_lock lock(pimpl_->rwmutex);
    pimpl_->removeExpiredNow();
    auto it = pimpl_->store.lower_bound(startKey);
    while (it != pimpl_->store.end() && out.size() < count) {
        out.emplace_back(it->first, it->second.value);
        ++it;
    }
    return out;
}

std::optional<std::pair<std::string, std::string>> KVStore::removeOneExpiredEntry() {
    std::unique_lock lock(pimpl_->rwmutex);
    auto now = SteadyClock::now();
    if (pimpl_->expiryIndex.empty()) return std::nullopt;
    auto it = pimpl_->expiryIndex.begin();
    if (it->when > now) return std::nullopt;
    std::string key = it->key;
    uint64_t seq = it->seq;
    pimpl_->expiryIndex.erase(it);
    auto sit = pimpl_->store.find(key);
    if (sit != pimpl_->store.end() && sit->second.seq == seq) {
        auto pair = std::make_pair(sit->first, sit->second.value);
        pimpl_->store.erase(sit);
        uint64_t dseq = pimpl_->seqCounter++;
        pimpl_->wal_append_del(dseq, pair.first);
        return pair;
    }
    return std::nullopt;
}

size_t KVStore::size() {
    std::unique_lock lock(pimpl_->rwmutex);
    pimpl_->removeExpiredNow();
    return pimpl_->store.size();
}

void KVStore::flush() {
    std::unique_lock lock(pimpl_->rwmutex);
    if (pimpl_->wal_out.is_open()) pimpl_->wal_out.flush();
}
}
