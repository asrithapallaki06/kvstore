// Small self-contained tests for the parser, the store, LRU eviction and AOF recovery.
// Build and run: cmake --build build && ./build/unit_tests
#include <unistd.h>

#include <cstdio>
#include <fstream>
#include <string>
#include <thread>
#include <vector>

#include "aof.hpp"
#include "commands.hpp"
#include "resp.hpp"
#include "store.hpp"

static int failures = 0;
#define CHECK(cond)                                                          \
    do {                                                                     \
        if (!(cond)) {                                                       \
            std::fprintf(stderr, "FAIL %s:%d  %s\n", __FILE__, __LINE__, #cond); \
            ++failures;                                                      \
        }                                                                    \
    } while (0)

using namespace kv;

static void test_parser() {
    auto r = parse_command("*2\r\n$3\r\nGET\r\n$3\r\nkey\r\n");
    CHECK(r.status == ParseStatus::Ok);
    CHECK(r.args.size() == 2 && r.args[0] == "GET" && r.args[1] == "key");
    CHECK(r.consumed == 22);

    // Every prefix of a valid command is "incomplete", never an error or a crash.
    std::string full = "*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$5\r\nhe\r\no\r\n";
    for (size_t i = 0; i < full.size(); ++i)
        CHECK(parse_command(std::string_view(full).substr(0, i)).status == ParseStatus::Incomplete);
    auto binary = parse_command(full);
    CHECK(binary.status == ParseStatus::Ok && binary.args[2] == "he\r\no");  // values may contain \r\n

    CHECK(parse_command("PING\r\n").args == std::vector<std::string>{"PING"});
    CHECK(parse_command("SET  a   b\n").args.size() == 3);
    CHECK(parse_command("*1\r\n$abc\r\n").status == ParseStatus::Error);
    CHECK(parse_command("*-5\r\n").status == ParseStatus::Error);
    CHECK(parse_command("*1\r\n$3\r\nGETxx").status == ParseStatus::Error);
}

static void test_commands() {
    Store s;
    ServerStats st;
    auto run = [&](std::vector<std::string> a) { std::string out; execute(s, st, a, out); return out; };
    CHECK(run({"SET", "a", "1"}) == "+OK\r\n");
    CHECK(run({"get", "a"}) == "$1\r\n1\r\n");
    CHECK(run({"GET", "missing"}) == "$-1\r\n");
    CHECK(run({"INCR", "a"}) == ":2\r\n");
    CHECK(run({"INCRBY", "a", "-5"}) == ":-3\r\n");
    CHECK(run({"SET", "s", "x"}) == "+OK\r\n");
    CHECK(run({"INCR", "s"}).rfind("-ERR", 0) == 0);
    CHECK(run({"SET", "big", "9223372036854775807"}) == "+OK\r\n");
    CHECK(run({"INCR", "big"}).rfind("-ERR", 0) == 0);  // overflow is an error, not a wrap
    CHECK(run({"APPEND", "s", "yz"}) == ":3\r\n");
    CHECK(run({"MGET", "a", "nope"}) == "*2\r\n$2\r\n-3\r\n$-1\r\n");
    CHECK(run({"EXISTS", "a", "s", "nope"}) == ":2\r\n");
    CHECK(run({"DEL", "a", "nope"}) == ":1\r\n");
    CHECK(run({"GET"}).rfind("-ERR wrong number", 0) == 0);
    CHECK(run({"NOPE"}).rfind("-ERR unknown", 0) == 0);
}

static void test_lru() {
    // ~200 bytes per entry against a 64 KB limit split over 4 shards.
    Store s(64 * 1024, 4);
    std::string value(100, 'v');
    for (int i = 0; i < 1000; ++i) {
        s.set("key" + std::to_string(i), value);
        s.get("key0");  // keep touching key0 so it stays recently used
    }
    CHECK(s.memory_used() <= 64 * 1024);
    CHECK(s.size() < 1000);
    CHECK(s.evictions() > 0);
    CHECK(s.get("key0").has_value());   // recently used: kept
    CHECK(!s.get("key1").has_value());  // oldest untouched: evicted
    CHECK(s.get("key999").has_value()); // newest: kept
}

static void test_concurrency() {
    Store s;
    std::vector<std::thread> ts;
    for (int t = 0; t < 8; ++t)
        ts.emplace_back([&] { for (int i = 0; i < 10000; ++i) s.incr_by("counter", 1); });
    for (auto& t : ts) t.join();
    CHECK(s.get("counter") == "80000");  // no lost updates
}

static void test_aof_recovery() {
    char tmpl[] = "/tmp/kvtestXXXXXX";
    std::string path = std::string(mkdtemp(tmpl)) + "/test.aof";
    {
        Store s;
        Aof aof(path, FsyncPolicy::Always);
        aof.open_for_append();
        s.set_write_logger([&](const std::string& c) { aof.append(c); });
        s.set("a", "1");
        s.incr_by("a", 5);
        s.set("b", "gone");
        s.del("b");
        s.append("c", "hello");
    }
    // Simulate a crash in the middle of writing a command.
    { std::ofstream(path, std::ios::app) << "*3\r\n$3\r\nSET\r\n$1\r\nd"; }
    Store s2;
    Aof aof2(path, FsyncPolicy::Always);
    LoadStats ls = aof2.load([&](const std::vector<std::string>& a) { replay(s2, a); });
    CHECK(ls.commands == 5);
    CHECK(ls.truncated_bytes > 0);
    CHECK(s2.get("a") == "6");
    CHECK(!s2.exists("b"));
    CHECK(s2.get("c") == "hello");
    CHECK(!s2.exists("d"));
    // After truncation, the file loads cleanly with nothing cut.
    Store s3;
    CHECK(Aof(path, FsyncPolicy::No).load([&](const auto& a) { replay(s3, a); }).truncated_bytes == 0);
}

int main() {
    test_parser();
    test_commands();
    test_lru();
    test_concurrency();
    test_aof_recovery();
    if (failures) {
        std::fprintf(stderr, "%d check(s) failed\n", failures);
        return 1;
    }
    std::puts("All unit tests passed");
    return 0;
}
