#include "aof.hpp"

#include <fcntl.h>
#include <unistd.h>

#include <cerrno>
#include <chrono>
#include <cstring>
#include <fstream>
#include <sstream>
#include <stdexcept>

#include "resp.hpp"

namespace kv {

Aof::Aof(std::string path, FsyncPolicy policy) : path_(std::move(path)), policy_(policy) {}

Aof::~Aof() {
    {
        std::lock_guard lock(mu_);
        stopping_ = true;
    }
    cv_.notify_all();
    if (flusher_.joinable()) flusher_.join();
    if (fd_ >= 0) {
        std::lock_guard lock(mu_);
        flush_locked();
        ::fsync(fd_);
        ::close(fd_);
    }
}

LoadStats Aof::load(const std::function<void(const std::vector<std::string>&)>& apply) {
    LoadStats stats;
    auto start = std::chrono::steady_clock::now();
    std::ifstream in(path_, std::ios::binary);
    if (!in) return stats;  // no file yet: fresh start
    std::stringstream ss;
    ss << in.rdbuf();
    const std::string data = ss.str();

    std::string_view rest(data);
    size_t good = 0;
    while (!rest.empty()) {
        ParseResult r = parse_command(rest);
        if (r.status != ParseStatus::Ok) break;  // incomplete or corrupt tail
        apply(r.args);
        ++stats.commands;
        good += r.consumed;
        rest.remove_prefix(r.consumed);
    }
    if (good < data.size()) {
        stats.truncated_bytes = data.size() - good;
        if (::truncate(path_.c_str(), static_cast<off_t>(good)) != 0)
            throw std::runtime_error("could not truncate damaged AOF: " + std::string(strerror(errno)));
    }
    stats.millis = std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now() - start).count();
    return stats;
}

void Aof::open_for_append() {
    fd_ = ::open(path_.c_str(), O_WRONLY | O_CREAT | O_APPEND | O_CLOEXEC, 0644);
    if (fd_ < 0) throw std::runtime_error("cannot open AOF " + path_ + ": " + strerror(errno));
    if (policy_ != FsyncPolicy::Always) flusher_ = std::thread([this] { background_loop(); });
}

void Aof::append(const std::string& command) {
    std::lock_guard lock(mu_);
    buffer_ += command;
    if (policy_ == FsyncPolicy::Always) {
        flush_locked();
        ::fdatasync(fd_);
    }
}

void Aof::flush_locked() {
    size_t off = 0;
    while (off < buffer_.size()) {
        ssize_t n = ::write(fd_, buffer_.data() + off, buffer_.size() - off);
        if (n < 0) {
            if (errno == EINTR) continue;
            throw std::runtime_error(std::string("AOF write failed: ") + strerror(errno));
        }
        off += static_cast<size_t>(n);
    }
    buffer_.clear();
}

void Aof::background_loop() {
    // Writes the buffer to the file every 100 ms and fsyncs once a second, so one slow
    // disk sync never blocks the threads serving clients.
    auto last_sync = std::chrono::steady_clock::now();
    std::unique_lock lock(mu_);
    while (!stopping_) {
        cv_.wait_for(lock, std::chrono::milliseconds(100));
        std::string pending;
        pending.swap(buffer_);
        lock.unlock();
        size_t off = 0;
        while (off < pending.size()) {
            ssize_t n = ::write(fd_, pending.data() + off, pending.size() - off);
            if (n < 0 && errno == EINTR) continue;
            if (n < 0) break;  // disk full etc.: drop rather than crash the server
            off += static_cast<size_t>(n);
        }
        auto now = std::chrono::steady_clock::now();
        if (policy_ == FsyncPolicy::EverySec && now - last_sync >= std::chrono::seconds(1)) {
            ::fdatasync(fd_);
            last_sync = now;
        }
        lock.lock();
    }
}

}  // namespace kv
