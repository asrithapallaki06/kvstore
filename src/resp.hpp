// RESP (REdis Serialization Protocol) parsing and encoding.
// Clients send commands as arrays of bulk strings:  *2\r\n$3\r\nGET\r\n$3\r\nkey\r\n
// Inline commands ("PING\r\n"), which redis-cli and telnet can send, are accepted too.
#pragma once

#include <string>
#include <string_view>
#include <vector>

namespace kv {

enum class ParseStatus { Ok, Incomplete, Error };

struct ParseResult {
    ParseStatus status;
    size_t consumed = 0;            // bytes used from the buffer when status == Ok
    std::vector<std::string> args;  // the command and its arguments
    std::string error;
};

// Parses one command from the front of `buf`. Never reads past the buffer end.
ParseResult parse_command(std::string_view buf);

// Encoders append a reply to `out`.
void reply_simple(std::string& out, std::string_view s);   // +OK
void reply_error(std::string& out, std::string_view s);    // -ERR ...
void reply_int(std::string& out, long long n);             // :42
void reply_bulk(std::string& out, std::string_view s);     // $5\r\nhello
void reply_null(std::string& out);                         // $-1

// Encodes a command as a RESP array; used to write the append-only file.
std::string encode_command(const std::vector<std::string>& args);

}  // namespace kv
