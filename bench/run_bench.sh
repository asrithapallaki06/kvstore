#!/usr/bin/env bash
# Benchmark kvstore against real Redis with redis-benchmark (ships with Redis).
# Both run with append-only persistence and fsync every second, so it's a fair fight.
#
# Usage: ./bench/run_bench.sh            (needs redis-server and redis-benchmark installed)
set -euo pipefail
cd "$(dirname "$0")/.."
KV=./build/kvstore
REQUESTS=${REQUESTS:-200000}
CLIENTS=${CLIENTS:-50}
TMP=$(mktemp -d)

$KV --port 7101 --aof "$TMP/kv.aof" >/dev/null 2>&1 &
KV_PID=$!
redis-server --port 7102 --save '' --appendonly yes --appendfsync everysec --dir "$TMP" --daemonize yes >/dev/null
trap 'kill $KV_PID 2>/dev/null; redis-cli -p 7102 shutdown nosave >/dev/null 2>&1; rm -rf "$TMP"' EXIT
sleep 1

echo "Machine: $(nproc) cores, $(grep -m1 'model name' /proc/cpuinfo | cut -d: -f2 | xargs)"
echo "Redis: $(redis-server --version | grep -o "v=[0-9.]*" | cut -c3-)"
echo "$REQUESTS requests, $CLIENTS clients, random keys from a 100K keyspace"
printf "\n%-10s %-9s %-5s %12s %9s %9s\n" server pipeline cmd ops/sec p50_ms p99_ms
for P in 1 16; do
  for target in kvstore:7101 redis:7102; do
    name=${target%:*}; port=${target#*:}
    redis-benchmark -p "$port" -t set,get -n "$REQUESTS" -c "$CLIENTS" -P "$P" -r 100000 --csv 2>/dev/null \
      | tail -n +2 | tr -d '"' \
      | awk -F, -v n="$name" -v p="$P" '{printf "%-10s %-9s %-5s %12.0f %9s %9s\n", n, p, $1, $2, $5, $7}'
  done
done

echo
echo "Crash recovery: write 100K keys, kill -9, restart"
kill $KV_PID; wait $KV_PID 2>/dev/null || true
$KV --port 7101 --aof "$TMP/recovery.aof" >/dev/null 2>&1 &
KV_PID=$!
sleep 0.5
redis-benchmark -p 7101 -t set -n 100000 -r 100000000 -c 20 -P 16 -q >/dev/null 2>&1
sleep 1.5   # let the once-a-second fsync land
kill -9 $KV_PID; wait $KV_PID 2>/dev/null || true
$KV --port 7101 --aof "$TMP/recovery.aof" > "$TMP/restart.log" 2>&1 &
KV_PID=$!
sleep 1
head -1 "$TMP/restart.log"
