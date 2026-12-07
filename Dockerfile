# Linux build environment: the server uses epoll, which only exists on Linux.
# Also installs real Redis so the benchmark can compare against it.
FROM ubuntu:24.04
RUN apt-get update && apt-get install -y --no-install-recommends \
      g++ cmake make redis-server redis-tools python3 python3-pip python3-pytest python3-redis procps \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /kvstore
COPY . .
RUN cmake -S . -B build -DCMAKE_BUILD_TYPE=Release && cmake --build build -j
EXPOSE 6380
# Default: run the server. Override the command to run tests or benchmarks (see README).
CMD ["./build/kvstore", "--port", "6380", "--aof", "/data/appendonly.aof"]
