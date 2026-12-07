#include "resp.hpp"

#include <charconv>

namespace kv {
namespace {

constexpr long long kMaxBulk = 512LL * 1024 * 1024;  // same 512 MB limit as Redis
constexpr long long kMaxArgs = 1024 * 1024;

ParseResult incomplete() { return ParseResult{ParseStatus::Incomplete, 0, {}, {}}; }
ParseResult error(const char* msg) { return ParseResult{ParseStatus::Error, 0, {}, msg}; }

// Reads an integer line like "123\r\n" starting at pos. Returns false if incomplete.
bool read_int_line(std::string_view buf, size_t& pos, long long& value, bool& bad) {
    size_t end = buf.find("\r\n", pos);
    if (end == std::string_view::npos) {
        // A length line that's already huge without a terminator is garbage.
        bad = buf.size() - pos > 32;
        return false;
    }
    auto [ptr, ec] = std::from_chars(buf.data() + pos, buf.data() + end, value);
    if (ec != std::errc() || ptr != buf.data() + end) {
        bad = true;
        return false;
    }
    pos = end + 2;
    return true;
}

ParseResult parse_inline(std::string_view buf) {
    size_t end = buf.find('\n');
    if (end == std::string_view::npos) {
        if (buf.size() > 64 * 1024) return error("inline command too long");
        return incomplete();
    }
    std::string_view line = buf.substr(0, end);
    if (!line.empty() && line.back() == '\r') line.remove_suffix(1);
    ParseResult r{ParseStatus::Ok, end + 1, {}, {}};
    size_t i = 0;
    while (i < line.size()) {
        while (i < line.size() && line[i] == ' ') ++i;
        size_t j = i;
        while (j < line.size() && line[j] != ' ') ++j;
        if (j > i) r.args.emplace_back(line.substr(i, j - i));
        i = j;
    }
    return r;
}

}  // namespace

ParseResult parse_command(std::string_view buf) {
    if (buf.empty()) return incomplete();
    if (buf[0] != '*') return parse_inline(buf);

    size_t pos = 1;
    long long count = 0;
    bool bad = false;
    if (!read_int_line(buf, pos, count, bad))
        return bad ? error("invalid multibulk length")
                   : incomplete();
    if (count < 0 || count > kMaxArgs) return error("invalid multibulk length");

    ParseResult r{ParseStatus::Ok, 0, {}, {}};
    r.args.reserve(static_cast<size_t>(count));
    for (long long i = 0; i < count; ++i) {
        if (pos >= buf.size()) return incomplete();
        if (buf[pos] != '$') return error("expected '$'");
        ++pos;
        long long len = 0;
        if (!read_int_line(buf, pos, len, bad))
            return bad ? error("invalid bulk length")
                       : incomplete();
        if (len < 0 || len > kMaxBulk) return error("invalid bulk length");
        if (buf.size() - pos < static_cast<size_t>(len) + 2) return incomplete();
        if (buf.substr(pos + len, 2) != "\r\n") return error("bad bulk terminator");
        r.args.emplace_back(buf.substr(pos, static_cast<size_t>(len)));
        pos += static_cast<size_t>(len) + 2;
    }
    r.consumed = pos;
    return r;
}

void reply_simple(std::string& out, std::string_view s) {
    out += '+'; out += s; out += "\r\n";
}
void reply_error(std::string& out, std::string_view s) {
    out += '-'; out += s; out += "\r\n";
}
void reply_int(std::string& out, long long n) {
    out += ':'; out += std::to_string(n); out += "\r\n";
}
void reply_bulk(std::string& out, std::string_view s) {
    out += '$'; out += std::to_string(s.size()); out += "\r\n"; out += s; out += "\r\n";
}
void reply_null(std::string& out) { out += "$-1\r\n"; }

std::string encode_command(const std::vector<std::string>& args) {
    std::string out = "*" + std::to_string(args.size()) + "\r\n";
    for (const auto& a : args) reply_bulk(out, a);
    return out;
}

}  // namespace kv
