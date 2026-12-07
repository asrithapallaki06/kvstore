# kvstore

[![CI](https://github.com/asrithapallaki06/kvstore/actions/workflows/ci.yml/badge.svg)](https://github.com/asrithapallaki06/kvstore/actions/workflows/ci.yml)

An in-memory key-value store in C++20 that speaks the Redis protocol, so `redis-cli`,
`redis-benchmark` and any Redis client library work with it unchanged. It handles many clients
at once with a pool of epoll event loops, survives `kill -9` by replaying an append-only log,
and evicts the least recently used keys when it runs out of memory.

```
$ redis-cli -p 6380
127.0.0.1:6380> SET user:42 asritha
OK
127.0.0.1:6380> INCR visits
(integer) 1
127.0.0.1:6380> MGET user:42 visits missing
1) "asritha"
2) "1"
3) (nil)
```

## Why I built this

I used Redis for caching during my internship at Fiserv last summer, and I wanted to understand what was actually happening inside it.
I also used Redis all the time without knowing and I wanted to find out
how a server handles thousands of connections without a thread per client, how a database
avoids losing data when it crashes mid-write, and how close a from-scratch version can get to
the real thing.

## Results

Measured with `redis-benchmark`, the tool that ships with Redis, against real Redis 7.0.15
on the same machine (an 11-core Apple silicon MacBook, both running in Docker). Both use append-only persistence with an fsync every second.
50 clients, 200,000 requests, random keys. `bench/run_bench.sh` reproduces this.

| | kvstore | Redis | kvstore vs. Redis |
| --- | ---: | ---: | ---: |
| GET, ops/sec | 156,250 | 174,672 | 89% |
| SET, ops/sec | 160,901 | 178,094 | 90% |
| GET, ops/sec, 16 pipelined | 1,834,862 | 1,550,388 | 118% |
| SET, ops/sec, 16 pipelined | 1,307,190 | 970,874 | 135% |
| GET, p99 latency | 0.22 ms | 0.22 ms | |
| SET, p99 latency | 0.24 ms | 0.19 ms | |
| SET, p99 latency, 16 pipelined | 4.16 ms | 1.36 ms | |

**Crash recovery:** after writing 100,000 keys and killing the server with `kill -9`, it
restarts with every key in 61 ms.

What I noticed is that it beats Redis with batched commands because it uses all 11 cores 
while Redis uses one, but its worst-case latency is higher.

## How it works

**Networking.** A fixed pool of worker threads each runs its own `epoll` loop. All of them
watch the listening socket with `EPOLLEXCLUSIVE`, so the kernel wakes just one worker per new
connection, and that client stays on that worker for its lifetime. No connection is ever
touched by two threads, so connections need no locks. Sockets are non-blocking. A worker
reads everything available, runs every complete command in the buffer, and sends all the
replies with one `send`. That's how pipelining works, and it's why batched commands run so
much faster.

**Parsing.** `src/resp.cpp` parses RESP, Redis's wire format, incrementally. Half a command
just waits for more bytes, and every prefix of a valid command is checked in the unit tests.
Values are binary-safe, so they can contain `\r\n` or any byte.

**Storage.** The hash table is split into 64 shards, each with its own mutex, hash map and LRU
list. Two threads touching different keys almost never wait on each other. A read moves its
key to the front of the shard's list with `std::list::splice`, which is O(1).

**Eviction.** With `--maxmemory`, each shard gets an equal share of the budget. When a write
goes over it, the shard drops keys from the back of its list, the least recently used. Like
Redis's own LRU, this is approximate: it's exact within a shard, not across the whole store.

**Persistence.** Every change is appended to a log file as the RESP command that made it, and
on startup the file is replayed. Some details that took thought:
- **Order.** A change is logged while its shard is still locked, so the log has a key's writes
  in exactly the order they happened, even with many threads writing.
- **Crashes mid-write.** If the server dies halfway through writing a command, the file ends
  with half a command. On restart that tail is detected and cut off, and everything before it
  loads.
- **INCR is logged as SET.** The log records the result (`SET counter 42`), not the
  increment, so replaying it can never count twice.
- **fsync policy.** `always` syncs before every reply (no loss, slowest). The default,
  `everysec`, writes the buffer every 100 ms on a background thread and syncs once a second,
  so a slow disk never blocks a client. `no` leaves flushing to the OS.

## Commands

`GET` `SET` `DEL` `EXISTS` `MGET` `MSET` `INCR` `DECR` `INCRBY` `DECRBY` `APPEND` `DBSIZE`
`FLUSHALL` `PING` `ECHO` `INFO` `SELECT 0`

`SET` options like `EX` and `NX`, key expiry, and data types other than strings aren't
implemented yet.

## Running it

On Linux:

```bash
cmake -S . -B build && cmake --build build -j
./build/kvstore --port 6380 --maxmemory 100mb --appendfsync everysec
```

On a Mac (the server uses epoll, which is Linux-only), use Docker:

```bash
docker build -t kvstore .
docker run --rm -p 6380:6380 -v kvdata:/data kvstore         # run the server
docker run --rm kvstore ./build/unit_tests                   # unit tests
docker run --rm kvstore python3 -m pytest -q tests/test_integration.py  # integration tests
docker run --rm kvstore ./bench/run_bench.sh                 # benchmark vs. Redis
```

Options: `--port`, `--threads` (default: one per core), `--maxmemory` (e.g. `100mb`),
`--aof <file>` or `--no-aof`, and `--appendfsync always|everysec|no`.

## Tests

- **Unit tests** (`tests/unit_tests.cpp`): the parser on every partial input and malformed
  lengths, every command's reply, LRU order, 8 threads incrementing one counter with no lost
  updates, and recovery from a log with a half-written command at the end.
- **Integration tests** (`tests/test_integration.py`): the official Python Redis client against
  a live server. These cover pipelining 1,000 commands, 20 concurrent clients, binary values,
  a 5 MB value, eviction under `--maxmemory`, and 10,000 keys surviving `kill -9`.
- **CI** builds with AddressSanitizer and UBSan, so a memory error or undefined behavior fails the
  build, and runs both test suites on every push.

## Project layout

```
src/
  server.cpp     worker threads, epoll loops, connections
  resp.cpp       RESP parser and reply encoding
  commands.cpp   what each command does
  store.cpp      sharded hash table with per-shard LRU
  aof.cpp        append-only log, background fsync, crash recovery
tests/           unit_tests.cpp, test_integration.py
bench/           run_bench.sh
```

## What I'd add next

- Key expiry (`EXPIRE`, `SET ... EX`)
- Log compaction: rewriting the log from current data so it doesn't grow forever
- Hashes and lists

## About

Built by Asritha Pallaki, Computer Science and Business at the University of Georgia.
[LinkedIn](https://www.linkedin.com/in/asritha-pallaki-0469b031a)
