// The key-value data itself: a hash table split into shards, each with its own lock and
// its own LRU list. Splitting it lets worker threads that touch different keys run in
// parallel instead of waiting on one global lock.
#pragma once

#include <atomic>
#include <cstdint>
#include <functional>
#include <list>
#include <mutex>
#include <optional>
#include <string>
#include <unordered_map>
#include <vector>

namespace kv {

class Store {
public:
    // max_memory_bytes = 0 means no limit. When over the limit, the least recently used
    // keys in that shard are evicted first.
    explicit Store(size_t max_memory_bytes = 0, size_t shard_count = 64);

    std::optional<std::string> get(const std::string& key);
    void set(const std::string& key, std::string value);
    bool del(const std::string& key);
    bool exists(const std::string& key);
    // Adds delta to an integer value (a missing key counts as 0). Returns nullopt if the
    // current value isn't an integer or the result would overflow.
    std::optional<long long> incr_by(const std::string& key, long long delta);
    size_t append(const std::string& key, const std::string& suffix);
    void clear();

    // Called with each change as a RESP command, while the key's shard is still locked,
    // so the log records changes to a key in exactly the order they happened.
    using WriteLogger = std::function<void(const std::string&)>;
    void set_write_logger(WriteLogger logger) { logger_ = std::move(logger); }

    size_t size() const;
    size_t memory_used() const;
    uint64_t evictions() const { return evictions_.load(std::memory_order_relaxed); }

private:
    struct Entry {
        std::string key;
        std::string value;
    };
    struct Shard {
        mutable std::mutex mu;
        std::list<Entry> lru;  // front = most recently used
        std::unordered_map<std::string, std::list<Entry>::iterator> index;
        size_t bytes = 0;
    };

    static size_t entry_size(const std::string& key, const std::string& value);
    Shard& shard_for(const std::string& key);
    void evict_if_needed(Shard& s);  // caller holds s.mu

    void log(std::initializer_list<std::string> args);

    std::vector<Shard> shards_;
    WriteLogger logger_;
    size_t shard_budget_;  // bytes per shard, 0 = unlimited
    std::atomic<uint64_t> evictions_{0};
};

}  // namespace kv
