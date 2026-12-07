// Runs one command against the store and appends the RESP reply.
#pragma once

#include <atomic>
#include <string>
#include <vector>

#include "store.hpp"

namespace kv {

struct ServerStats {
    std::atomic<uint64_t> commands{0};
    std::atomic<uint64_t> connections{0};
    std::atomic<int> clients{0};
};

void execute(Store& store, ServerStats& stats, const std::vector<std::string>& args, std::string& out);

// Applies a command read back from the append-only file (writes only, no reply).
void replay(Store& store, const std::vector<std::string>& args);

}  // namespace kv
