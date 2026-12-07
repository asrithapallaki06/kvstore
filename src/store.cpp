#include "store.hpp"

#include <charconv>
#include <functional>

#include "resp.hpp"

namespace kv {

// Rough per-entry overhead: list node, hash bucket, two std::string headers.
constexpr size_t kEntryOverhead = 96;

Store::Store(size_t max_memory_bytes, size_t shard_count)
    : shards_(shard_count), shard_budget_(max_memory_bytes / shard_count) {}

size_t Store::entry_size(const std::string& key, const std::string& value) {
    return key.size() + value.size() + kEntryOverhead;
}

Store::Shard& Store::shard_for(const std::string& key) {
    return shards_[std::hash<std::string>{}(key) % shards_.size()];
}

void Store::log(std::initializer_list<std::string> args) {
    if (logger_) logger_(encode_command(std::vector<std::string>(args)));
}

void Store::evict_if_needed(Shard& s) {
    if (shard_budget_ == 0) return;
    // Keep at least one entry so a single large value can still be stored.
    while (s.bytes > shard_budget_ && s.lru.size() > 1) {
        Entry& victim = s.lru.back();
        s.bytes -= entry_size(victim.key, victim.value);
        s.index.erase(victim.key);
        s.lru.pop_back();
        evictions_.fetch_add(1, std::memory_order_relaxed);
    }
}

std::optional<std::string> Store::get(const std::string& key) {
    Shard& s = shard_for(key);
    std::lock_guard lock(s.mu);
    auto it = s.index.find(key);
    if (it == s.index.end()) return std::nullopt;
    s.lru.splice(s.lru.begin(), s.lru, it->second);  // mark as recently used, O(1)
    return it->second->value;
}

void Store::set(const std::string& key, std::string value) {
    Shard& s = shard_for(key);
    std::lock_guard lock(s.mu);
    auto it = s.index.find(key);
    if (it != s.index.end()) {
        Entry& e = *it->second;
        s.bytes = s.bytes - entry_size(e.key, e.value) + entry_size(key, value);
        e.value = std::move(value);
        s.lru.splice(s.lru.begin(), s.lru, it->second);
    } else {
        s.bytes += entry_size(key, value);
        s.lru.push_front(Entry{key, std::move(value)});
        s.index.emplace(key, s.lru.begin());
    }
    log({"SET", key, s.lru.begin()->value});
    evict_if_needed(s);
}

bool Store::del(const std::string& key) {
    Shard& s = shard_for(key);
    std::lock_guard lock(s.mu);
    auto it = s.index.find(key);
    if (it == s.index.end()) return false;
    s.bytes -= entry_size(it->second->key, it->second->value);
    s.lru.erase(it->second);
    s.index.erase(it);
    log({"DEL", key});
    return true;
}

bool Store::exists(const std::string& key) {
    Shard& s = shard_for(key);
    std::lock_guard lock(s.mu);
    return s.index.count(key) > 0;
}

std::optional<long long> Store::incr_by(const std::string& key, long long delta) {
    Shard& s = shard_for(key);
    std::lock_guard lock(s.mu);
    long long current = 0;
    auto it = s.index.find(key);
    if (it != s.index.end()) {
        const std::string& v = it->second->value;
        auto [ptr, ec] = std::from_chars(v.data(), v.data() + v.size(), current);
        if (ec != std::errc() || ptr != v.data() + v.size() || v.empty()) return std::nullopt;
    }
    long long result;
    if (__builtin_add_overflow(current, delta, &result)) return std::nullopt;
    std::string value = std::to_string(result);
    if (it != s.index.end()) {
        Entry& e = *it->second;
        s.bytes = s.bytes - entry_size(e.key, e.value) + entry_size(key, value);
        e.value = std::move(value);
        s.lru.splice(s.lru.begin(), s.lru, it->second);
    } else {
        s.bytes += entry_size(key, value);
        s.lru.push_front(Entry{key, std::move(value)});
        s.index.emplace(key, s.lru.begin());
    }
    // Logged as SET of the result, so replaying the log can never double-count.
    log({"SET", key, s.lru.begin()->value});
    evict_if_needed(s);
    return result;
}

size_t Store::append(const std::string& key, const std::string& suffix) {
    Shard& s = shard_for(key);
    std::lock_guard lock(s.mu);
    auto it = s.index.find(key);
    size_t len;
    if (it == s.index.end()) {
        s.bytes += entry_size(key, suffix);
        s.lru.push_front(Entry{key, suffix});
        s.index.emplace(key, s.lru.begin());
        len = suffix.size();
    } else {
        Entry& e = *it->second;
        e.value += suffix;
        s.bytes += suffix.size();
        s.lru.splice(s.lru.begin(), s.lru, it->second);
        len = e.value.size();
    }
    log({"APPEND", key, suffix});
    evict_if_needed(s);
    return len;
}

void Store::clear() {
    // Lock every shard (always in the same order, so no deadlock) so the log entry
    // lands between the writes that came before and after.
    std::vector<std::unique_lock<std::mutex>> locks;
    locks.reserve(shards_.size());
    for (Shard& s : shards_) locks.emplace_back(s.mu);
    for (Shard& s : shards_) {
        s.index.clear();
        s.lru.clear();
        s.bytes = 0;
    }
    log({"FLUSHALL"});
}

size_t Store::size() const {
    size_t n = 0;
    for (const Shard& s : shards_) {
        std::lock_guard lock(s.mu);
        n += s.index.size();
    }
    return n;
}

size_t Store::memory_used() const {
    size_t n = 0;
    for (const Shard& s : shards_) {
        std::lock_guard lock(s.mu);
        n += s.bytes;
    }
    return n;
}

}  // namespace kv
