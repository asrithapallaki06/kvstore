"""End-to-end tests: talk to a running kvstore with the official Redis client (redis-py).

Run:  pip install redis pytest && pytest tests/test_integration.py -v
Builds are expected at build/kvstore (cmake -S . -B build && cmake --build build).
"""
import os
import signal
import socket
import subprocess
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pytest
import redis

BINARY = Path(os.environ.get("KVSTORE_BIN", Path(__file__).resolve().parent.parent / "build" / "kvstore"))


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def start(tmp_path, *extra):
    port = free_port()
    proc = subprocess.Popen([str(BINARY), "--port", str(port), "--aof", str(tmp_path / "test.aof"), *extra],
                            stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    client = redis.Redis(port=port, decode_responses=True, protocol=2)
    for _ in range(100):
        try:
            client.ping()
            return proc, client
        except redis.ConnectionError:
            time.sleep(0.05)
    proc.kill()
    raise RuntimeError("server did not start")


@pytest.fixture
def server(tmp_path):
    proc, client = start(tmp_path)
    yield client
    proc.terminate()
    proc.wait()


def test_basic_commands(server):
    assert server.set("name", "asritha")
    assert server.get("name") == "asritha"
    assert server.get("missing") is None
    assert server.incr("visits") == 1
    assert server.incrby("visits", 10) == 11
    assert server.mset({"a": "1", "b": "2"})
    assert server.mget("a", "b", "c") == ["1", "2", None]
    assert server.exists("a", "b", "c") == 2
    assert server.delete("a", "c") == 1
    assert server.append("name", "!") == 8
    assert server.dbsize() == 3  # name, visits, b


def test_errors_are_redis_errors(server):
    server.set("word", "hello")
    with pytest.raises(redis.ResponseError, match="not an integer"):
        server.incr("word")
    with pytest.raises(redis.ResponseError, match="unknown command"):
        server.execute_command("NOPE")


def test_binary_safe_values(server):
    raw = redis.Redis(port=server.connection_pool.connection_kwargs["port"], protocol=2)
    value = bytes(range(256)) * 10 + b"\r\n$-1\r\n"
    raw.set(b"bin", value)
    assert raw.get(b"bin") == value


def test_pipelining(server):
    pipe = server.pipeline(transaction=False)
    for i in range(1000):
        pipe.set(f"k{i}", i)
    for i in range(1000):
        pipe.get(f"k{i}")
    results = pipe.execute()
    assert results[1000:] == [str(i) for i in range(1000)]


def test_many_concurrent_clients(server):
    port = server.connection_pool.connection_kwargs["port"]

    def work(n):
        c = redis.Redis(port=port, protocol=2)
        for _ in range(500):
            c.incr("shared")
        return True

    with ThreadPoolExecutor(max_workers=20) as pool:
        assert all(pool.map(work, range(20)))
    assert server.get("shared") == "10000"  # no lost updates across worker threads


def test_large_value(server):
    big = "x" * (5 * 1024 * 1024)
    server.set("big", big)
    assert server.get("big") == big


def test_survives_kill_dash_9(tmp_path):
    """Write keys, kill the process with no chance to clean up, restart, check every key."""
    proc, client = start(tmp_path, "--appendfsync", "always")
    pipe = client.pipeline(transaction=False)
    for i in range(10_000):
        pipe.set(f"user:{i}", f"value-{i}")
    pipe.execute()
    client.incrby("counter", 42)
    client.delete("user:0")
    os.kill(proc.pid, signal.SIGKILL)
    proc.wait()

    proc2, client2 = start(tmp_path)
    try:
        assert client2.dbsize() == 10_000  # 9,999 users + counter
        assert client2.get("user:9999") == "value-9999"
        assert client2.get("user:0") is None
        assert client2.get("counter") == "42"
    finally:
        proc2.terminate()
        proc2.wait()


def test_lru_eviction(tmp_path):
    proc, client = start(tmp_path, "--maxmemory", "1mb", "--no-aof")
    try:
        for i in range(20_000):
            client.set(f"k{i}", "v" * 100)
        info = client.info()
        assert info["used_memory"] <= 1024 * 1024
        assert info["evicted_keys"] > 0
        assert client.get("k19999") == "v" * 100  # the newest key is kept
    finally:
        proc.terminate()
        proc.wait()
