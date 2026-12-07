// Network layer: a pool of worker threads, each running its own epoll event loop.
//
// Every worker watches the shared listening socket (EPOLLEXCLUSIVE wakes only one of
// them per new connection) plus the clients it has accepted. A client stays on the
// worker that accepted it, so no connection is ever touched by two threads.
// Pipelined commands are parsed in a batch and their replies sent with one write.
#include <arpa/inet.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <signal.h>
#include <sys/epoll.h>
#include <sys/socket.h>
#include <unistd.h>

#include <atomic>
#include <cctype>
#include <cerrno>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <memory>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>

#include "aof.hpp"
#include "commands.hpp"
#include "resp.hpp"
#include "store.hpp"

namespace {

std::atomic<bool> g_running{true};
void on_signal(int) { g_running = false; }

constexpr size_t kMaxQueryBuffer = 1024 * 1024 * 1024;  // 1 GB, like Redis's default limit

struct Config {
    int port = 6380;
    int threads = static_cast<int>(std::thread::hardware_concurrency());
    size_t maxmemory = 0;
    std::string aof_path = "appendonly.aof";
    bool aof_enabled = true;
    kv::FsyncPolicy fsync = kv::FsyncPolicy::EverySec;
};

struct Conn {
    std::string in;
    std::string out;
    size_t out_sent = 0;
    bool want_write = false;
};

class Worker {
public:
    Worker(int listen_fd, kv::Store& store, kv::ServerStats& stats)
        : listen_fd_(listen_fd), store_(store), stats_(stats) {
        epfd_ = epoll_create1(EPOLL_CLOEXEC);
        epoll_event ev{};
        ev.events = EPOLLIN | EPOLLEXCLUSIVE;
        ev.data.fd = listen_fd_;
        epoll_ctl(epfd_, EPOLL_CTL_ADD, listen_fd_, &ev);
    }
    ~Worker() {
        for (auto& [fd, _] : conns_) close(fd);
        close(epfd_);
    }

    void run() {
        std::vector<epoll_event> events(256);
        while (g_running) {
            int n = epoll_wait(epfd_, events.data(), static_cast<int>(events.size()), 200);
            for (int i = 0; i < n; ++i) {
                int fd = events[i].data.fd;
                if (fd == listen_fd_) { accept_all(); continue; }
                auto it = conns_.find(fd);
                if (it == conns_.end()) continue;
                bool keep = true;
                if (events[i].events & (EPOLLERR | EPOLLHUP)) keep = false;
                if (keep && (events[i].events & EPOLLIN)) keep = on_readable(fd, it->second);
                if (keep && (events[i].events & EPOLLOUT)) keep = flush(fd, it->second);
                if (!keep) close_conn(fd);
            }
        }
    }

private:
    void accept_all() {
        while (true) {
            int fd = accept4(listen_fd_, nullptr, nullptr, SOCK_NONBLOCK | SOCK_CLOEXEC);
            if (fd < 0) return;  // EAGAIN: another worker got it, or none left
            int one = 1;
            setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof one);
            epoll_event ev{};
            ev.events = EPOLLIN | EPOLLRDHUP;
            ev.data.fd = fd;
            epoll_ctl(epfd_, EPOLL_CTL_ADD, fd, &ev);
            conns_.emplace(fd, Conn{});
            stats_.connections.fetch_add(1, std::memory_order_relaxed);
            stats_.clients.fetch_add(1, std::memory_order_relaxed);
        }
    }

    bool on_readable(int fd, Conn& c) {
        char buf[16 * 1024];
        while (true) {
            ssize_t n = read(fd, buf, sizeof buf);
            if (n > 0) {
                c.in.append(buf, static_cast<size_t>(n));
                if (c.in.size() > kMaxQueryBuffer) return false;
                continue;
            }
            if (n == 0) return false;  // client closed
            if (errno == EAGAIN || errno == EWOULDBLOCK) break;
            if (errno == EINTR) continue;
            return false;
        }
        // Run every complete command in the buffer (pipelining), then reply in one write.
        std::string_view view(c.in);
        size_t used = 0;
        while (used < view.size()) {
            kv::ParseResult r = kv::parse_command(view.substr(used));
            if (r.status == kv::ParseStatus::Incomplete) break;
            if (r.status == kv::ParseStatus::Error) {
                kv::reply_error(c.out, "ERR Protocol error: " + r.error);
                flush(fd, c);
                return false;
            }
            used += r.consumed;
            kv::execute(store_, stats_, r.args, c.out);
        }
        c.in.erase(0, used);
        return flush(fd, c);
    }

    bool flush(int fd, Conn& c) {
        while (c.out_sent < c.out.size()) {
            ssize_t n = send(fd, c.out.data() + c.out_sent, c.out.size() - c.out_sent, MSG_NOSIGNAL);
            if (n > 0) { c.out_sent += static_cast<size_t>(n); continue; }
            if (n < 0 && errno == EINTR) continue;
            if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) break;
            return false;
        }
        bool pending = c.out_sent < c.out.size();
        if (!pending) { c.out.clear(); c.out_sent = 0; }
        if (pending != c.want_write) {  // only watch for "writable" while output is waiting
            epoll_event ev{};
            ev.events = EPOLLIN | EPOLLRDHUP | (pending ? static_cast<uint32_t>(EPOLLOUT) : 0u);
            ev.data.fd = fd;
            epoll_ctl(epfd_, EPOLL_CTL_MOD, fd, &ev);
            c.want_write = pending;
        }
        return true;
    }

    void close_conn(int fd) {
        epoll_ctl(epfd_, EPOLL_CTL_DEL, fd, nullptr);
        close(fd);
        conns_.erase(fd);
        stats_.clients.fetch_sub(1, std::memory_order_relaxed);
    }

    int listen_fd_;
    int epfd_;
    kv::Store& store_;
    kv::ServerStats& stats_;
    std::unordered_map<int, Conn> conns_;
};

size_t parse_size(const std::string& s) {
    char* end = nullptr;
    double v = std::strtod(s.c_str(), &end);
    std::string unit(end);
    for (auto& ch : unit) ch = static_cast<char>(std::tolower(static_cast<unsigned char>(ch)));
    if (unit == "kb") v *= 1024;
    else if (unit == "mb") v *= 1024 * 1024;
    else if (unit == "gb") v *= 1024.0 * 1024 * 1024;
    return static_cast<size_t>(v);
}

Config parse_args(int argc, char** argv) {
    Config cfg;
    for (int i = 1; i < argc; ++i) {
        std::string a = argv[i];
        auto next = [&]() -> std::string {
            if (i + 1 >= argc) { std::fprintf(stderr, "missing value for %s\n", a.c_str()); std::exit(2); }
            return argv[++i];
        };
        if (a == "--port") cfg.port = std::stoi(next());
        else if (a == "--threads") cfg.threads = std::stoi(next());
        else if (a == "--maxmemory") cfg.maxmemory = parse_size(next());
        else if (a == "--aof") cfg.aof_path = next();
        else if (a == "--no-aof") cfg.aof_enabled = false;
        else if (a == "--appendfsync") {
            std::string p = next();
            if (p == "always") cfg.fsync = kv::FsyncPolicy::Always;
            else if (p == "no") cfg.fsync = kv::FsyncPolicy::No;
            else cfg.fsync = kv::FsyncPolicy::EverySec;
        } else {
            std::printf("usage: kvstore [--port 6380] [--threads N] [--maxmemory 100mb]\n"
                        "               [--aof appendonly.aof | --no-aof] [--appendfsync always|everysec|no]\n");
            std::exit(a == "--help" ? 0 : 2);
        }
    }
    if (cfg.threads < 1) cfg.threads = 1;
    return cfg;
}

}  // namespace

int main(int argc, char** argv) {
    Config cfg = parse_args(argc, argv);
    signal(SIGINT, on_signal);
    signal(SIGTERM, on_signal);
    signal(SIGPIPE, SIG_IGN);

    kv::Store store(cfg.maxmemory);
    kv::ServerStats stats;

    std::unique_ptr<kv::Aof> aof;
    if (cfg.aof_enabled) {
        aof = std::make_unique<kv::Aof>(cfg.aof_path, cfg.fsync);
        kv::LoadStats ls = aof->load([&](const std::vector<std::string>& args) { kv::replay(store, args); });
        std::printf("Loaded %zu commands from %s in %.1f ms (%zu keys)\n", ls.commands, cfg.aof_path.c_str(),
                    ls.millis, store.size());
        if (ls.truncated_bytes)
            std::printf("Cut %zu bytes of a half-written command from the end of the AOF\n", ls.truncated_bytes);
        aof->open_for_append();
        store.set_write_logger([&aof](const std::string& cmd) { aof->append(cmd); });
    }

    int lfd = socket(AF_INET, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0);
    int one = 1;
    setsockopt(lfd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof one);
    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = htonl(INADDR_ANY);
    addr.sin_port = htons(static_cast<uint16_t>(cfg.port));
    if (bind(lfd, reinterpret_cast<sockaddr*>(&addr), sizeof addr) < 0 || listen(lfd, 1024) < 0) {
        std::perror("bind/listen");
        return 1;
    }
    std::printf("kvstore listening on port %d with %d worker threads\n", cfg.port, cfg.threads);
    std::fflush(stdout);

    std::vector<std::unique_ptr<Worker>> workers;
    std::vector<std::thread> threads;
    for (int i = 0; i < cfg.threads; ++i) workers.push_back(std::make_unique<Worker>(lfd, store, stats));
    for (auto& w : workers) threads.emplace_back([&w] { w->run(); });
    for (auto& t : threads) t.join();

    close(lfd);
    std::printf("Shutting down\n");
    return 0;
}
