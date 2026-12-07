// Append-only file: every change is written to disk as the RESP command that made it.
// On restart the file is replayed to rebuild the data, the same idea as Redis's AOF.
#pragma once

#include <condition_variable>
#include <functional>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

namespace kv {

enum class FsyncPolicy {
    Always,    // fsync before replying: no data loss, slowest
    EverySec,  // background fsync once a second: lose at most ~1 s on power loss (default)
    No,        // let the OS decide when to flush
};

struct LoadStats {
    size_t commands = 0;
    size_t truncated_bytes = 0;  // partial command at the end from a crash mid-write
    double millis = 0;
};

class Aof {
public:
    Aof(std::string path, FsyncPolicy policy);
    ~Aof();

    // Replays the file through `apply`. A half-written command at the end (a crash
    // during a write) is cut off so the file is valid again before new appends.
    LoadStats load(const std::function<void(const std::vector<std::string>&)>& apply);

    void open_for_append();
    void append(const std::string& command);  // thread-safe

private:
    void flush_locked();
    void background_loop();

    std::string path_;
    FsyncPolicy policy_;
    int fd_ = -1;
    std::mutex mu_;
    std::string buffer_;
    std::condition_variable cv_;
    bool stopping_ = false;
    std::thread flusher_;
};

}  // namespace kv
