#include "commands.hpp"

#include <algorithm>
#include <cctype>
#include <charconv>
#include <climits>

#include "resp.hpp"

namespace kv {
namespace {

std::string upper(std::string s) {
    std::transform(s.begin(), s.end(), s.begin(), [](unsigned char c) { return std::toupper(c); });
    return s;
}

bool parse_ll(const std::string& s, long long& v) {
    auto [p, ec] = std::from_chars(s.data(), s.data() + s.size(), v);
    return ec == std::errc() && p == s.data() + s.size() && !s.empty();
}

void wrong_args(std::string& out, const std::string& cmd) {
    reply_error(out, "ERR wrong number of arguments for '" + cmd + "' command");
}

void reply_incr(std::string& out, const std::optional<long long>& r) {
    if (r) reply_int(out, *r);
    else reply_error(out, "ERR value is not an integer or out of range");
}

}  // namespace

void execute(Store& store, ServerStats& stats, const std::vector<std::string>& args, std::string& out) {
    stats.commands.fetch_add(1, std::memory_order_relaxed);
    if (args.empty()) return;
    const std::string cmd = upper(args[0]);
    const size_t n = args.size();

    if (cmd == "GET") {
        if (n != 2) return wrong_args(out, "get");
        if (auto v = store.get(args[1])) reply_bulk(out, *v);
        else reply_null(out);
    } else if (cmd == "SET") {
        // SET key value. Options like EX/NX aren't supported yet; reject them clearly.
        if (n != 3) return n < 3 ? wrong_args(out, "set") : reply_error(out, "ERR SET options are not supported");
        store.set(args[1], args[2]);
        reply_simple(out, "OK");
    } else if (cmd == "DEL" || cmd == "UNLINK") {
        if (n < 2) return wrong_args(out, "del");
        long long removed = 0;
        for (size_t i = 1; i < n; ++i) removed += store.del(args[i]);
        reply_int(out, removed);
    } else if (cmd == "EXISTS") {
        if (n < 2) return wrong_args(out, "exists");
        long long found = 0;
        for (size_t i = 1; i < n; ++i) found += store.exists(args[i]);
        reply_int(out, found);
    } else if (cmd == "MGET") {
        if (n < 2) return wrong_args(out, "mget");
        out += "*" + std::to_string(n - 1) + "\r\n";
        for (size_t i = 1; i < n; ++i) {
            if (auto v = store.get(args[i])) reply_bulk(out, *v);
            else reply_null(out);
        }
    } else if (cmd == "MSET") {
        if (n < 3 || n % 2 == 0) return wrong_args(out, "mset");
        for (size_t i = 1; i < n; i += 2) store.set(args[i], args[i + 1]);
        reply_simple(out, "OK");
    } else if (cmd == "INCR" || cmd == "DECR") {
        if (n != 2) return wrong_args(out, cmd == "INCR" ? "incr" : "decr");
        reply_incr(out, store.incr_by(args[1], cmd == "INCR" ? 1 : -1));
    } else if (cmd == "INCRBY" || cmd == "DECRBY") {
        long long d;
        if (n != 3) return wrong_args(out, cmd == "INCRBY" ? "incrby" : "decrby");
        if (!parse_ll(args[2], d) || (cmd == "DECRBY" && d == LLONG_MIN))
            return reply_error(out, "ERR value is not an integer or out of range");
        reply_incr(out, store.incr_by(args[1], cmd == "INCRBY" ? d : -d));
    } else if (cmd == "APPEND") {
        if (n != 3) return wrong_args(out, "append");
        reply_int(out, static_cast<long long>(store.append(args[1], args[2])));
    } else if (cmd == "DBSIZE") {
        reply_int(out, static_cast<long long>(store.size()));
    } else if (cmd == "FLUSHALL" || cmd == "FLUSHDB") {
        store.clear();
        reply_simple(out, "OK");
    } else if (cmd == "PING") {
        if (n == 2) reply_bulk(out, args[1]);
        else reply_simple(out, "PONG");
    } else if (cmd == "ECHO") {
        if (n != 2) return wrong_args(out, "echo");
        reply_bulk(out, args[1]);
    } else if (cmd == "INFO") {
        std::string info = "# Server\r\nkvstore_version:1.0\r\n# Clients\r\nconnected_clients:" +
                           std::to_string(stats.clients.load()) + "\r\n# Stats\r\ntotal_connections_received:" +
                           std::to_string(stats.connections.load()) + "\r\ntotal_commands_processed:" +
                           std::to_string(stats.commands.load()) + "\r\nevicted_keys:" +
                           std::to_string(store.evictions()) + "\r\n# Memory\r\nused_memory:" +
                           std::to_string(store.memory_used()) + "\r\n# Keyspace\r\ndb0:keys=" +
                           std::to_string(store.size()) + "\r\n";
        reply_bulk(out, info);
    } else if (cmd == "SELECT") {
        if (n == 2 && args[1] == "0") reply_simple(out, "OK");
        else reply_error(out, "ERR only database 0 is supported");
    } else if (cmd == "COMMAND" || cmd == "CONFIG") {
        // redis-cli and redis-benchmark ask for these on connect; an empty list is enough.
        out += "*0\r\n";
    } else if (cmd == "CLIENT") {
        reply_simple(out, "OK");  // client libraries send CLIENT SETINFO on connect
    } else {
        reply_error(out, "ERR unknown command '" + args[0] + "'");
    }
}

void replay(Store& store, const std::vector<std::string>& args) {
    if (args.empty()) return;
    const std::string cmd = upper(args[0]);
    if (cmd == "SET" && args.size() == 3) store.set(args[1], args[2]);
    else if (cmd == "DEL" && args.size() == 2) store.del(args[1]);
    else if (cmd == "APPEND" && args.size() == 3) store.append(args[1], args[2]);
    else if (cmd == "FLUSHALL") store.clear();
}

}  // namespace kv
