"""Count route lookups on deterministic sequential traces with an isolated Redis process."""
import argparse
import csv
import gzip
import hashlib
import io
import json
import platform
import random
import socket
import subprocess
import tempfile
import time
from collections import Counter, OrderedDict
from pathlib import Path

SEEDS = (19, 37, 71)
REPLICAS = (1, 2, 4, 8)
WORKLOADS = ("single", "80-20", "uniform")
MODES = ("catalog", "local-total", "local-total-restart", "local-each",
         "local-each-restart", "redis", "redis-outage", "hybrid", "hybrid-outage")
PHASES = ("initial", "gateway_restart", "redis_off", "redis_back")
BUDGET = 128
CALLS = 1024
TICK_MS = 25
TTL = 30_000 // TICK_MS
COUNTERS = ("invokes", "accepted", "catalog_reads", "cache_hits", "stale_rejections",
            "local_hits", "redis_hits", "redis_get", "redis_fill", "redis_invalidate", "redis_failed")
SOURCE = "baa160191bc2dafde0b1d148db1c86a913eec05a"

# A single Redis call updates both the value and the LRU index.
# The driver supplies logical time, including expiry, so the traces are reproducible.
LUA = """
local op, k, now, cap, ttl, generation = unpack(ARGV)
now, cap, ttl = tonumber(now), tonumber(cap), tonumber(ttl)
local function drop(key)
  redis.call('HDEL', 'routes', key)
  redis.call('HDEL', 'expiry', key)
  redis.call('ZREM', 'recency', key)
end
if op == 'get' then
  local exp = redis.call('HGET', 'expiry', k)
  if exp and tonumber(exp) <= now then drop(k) end
  local v = redis.call('HGET', 'routes', k)
  if not v then return 0 end
  redis.call('ZADD', 'recency', now, k)
  return tonumber(v)
elseif op == 'invalidate' then
  if redis.call('HGET', 'routes', k) == generation then drop(k) end
else
  redis.call('HSET', 'routes', k, generation)
  redis.call('HSET', 'expiry', k, now + ttl)
  redis.call('ZADD', 'recency', now, k)
  if redis.call('ZCARD', 'recency') > cap then
    drop(redis.call('ZRANGE', 'recency', 0, 0)[1])
  end
end
return 0
"""


class Redis:
    def __init__(self, path):
        self.path = Path(path)
        self.process = self.sock = self.stream = None

    def start(self):
        opts = ["--save", "", "--appendonly", "no", "--port", "0", "--dir", str(self.path),
                "--unixsocket", str(self.path / "private.sock"), "--unixsocketperm", "600"]
        self.process = subprocess.Popen(["redis-server", *opts], stdout=subprocess.PIPE,
                                        stderr=subprocess.STDOUT)
        for _ in range(500):
            if self.process.poll() is not None:
                raise RuntimeError(self.process.stdout.read().decode())
            try:
                if self.call("PING") == b"PONG":
                    break
            except OSError:
                time.sleep(.01)
        else:
            raise RuntimeError("Redis did not start")
        self.script = self.call("SCRIPT", "LOAD", LUA).decode()

    def close_client(self):
        if self.stream:
            self.stream.close()
        if self.sock:
            self.sock.close()
        self.sock = self.stream = None

    def stop(self):
        self.close_client()
        if self.process:
            if self.process.poll() is None:
                self.process.terminate()
            self.process.communicate(timeout=5)
            self.process = None

    def call(self, *args):
        if self.sock is None:
            sock = socket.socket(socket.AF_UNIX)
            try:
                sock.connect(str(self.path / "private.sock"))
            except OSError:
                sock.close()
                raise
            self.sock = sock
            self.stream = sock.makefile("rb")
        fields = [str(x).encode() for x in args]
        chunks = [b"*%d\r\n" % len(fields)]
        for field in fields:
            chunks.extend((b"$%d\r\n" % len(field), field, b"\r\n"))
        self.sock.sendall(b"".join(chunks))
        header = self.stream.readline()
        if header.startswith(b"+"):
            return header[1:-2]
        if header.startswith(b":"):
            return int(header[1:-2])
        if header.startswith(b"$"):
            return self.stream.read(int(header[1:-2]) + 2)[:-2]
        raise RuntimeError(header)

    def route(self, op, key, now, capacity, generation=0):
        return self.call("EVALSHA", self.script, "0", op, key, now, capacity, TTL, generation)


class Local:
    def __init__(self, capacity):
        self.entries = OrderedDict()
        self.capacity = capacity

    def route(self, op, key, now, generation=0):
        old = self.entries.get(key)
        if op == "get":
            if old and now < old[1]:
                self.entries.move_to_end(key)
                return old[0]
            self.entries.pop(key, None)
        elif op == "invalidate":
            if old and old[0] == generation:
                del self.entries[key]
        else:
            self.entries[key] = (generation, now + TTL)
            self.entries.move_to_end(key)
            if len(self.entries) > self.capacity:
                self.entries.popitem(last=False)
        return 0


def corpus(seed, workload):
    rng = random.Random(seed)
    if workload == "single":
        return [0] * CALLS
    if workload == "uniform":
        return [rng.randrange(512) for _ in range(CALLS)]
    # Exactly 819 of 1024 requests use the 20% hot subset (102/512 IDs).
    hot = [rng.randrange(102) for _ in range(819)]
    cold = [rng.randrange(102, 512) for _ in range(CALLS - len(hot))]
    trace = hot + cold
    rng.shuffle(trace)
    return trace


def owner(epoch):
    return ("B" if epoch == 2 else "A", epoch)


class Trial:
    def __init__(self, mode, replicas, redis):
        self.mode, self.replicas, self.redis = mode, replicas, redis
        self.has_local = mode.startswith(("local", "hybrid"))
        self.has_shared = mode.startswith(("redis", "hybrid"))
        self.capacity = BUDGET // replicas if "total" in mode else BUDGET
        self.shared_capacity = BUDGET
        if mode.startswith("hybrid"):
            self.capacity = (BUDGET // 2) // replicas
            self.shared_capacity = BUDGET // 2
        self.local = [Local(self.capacity) for _ in range(replicas)]
        self.generation = {}
        self.now = 0

    def candidate(self, gateway, key, counters):
        if self.has_local:
            value = self.local[gateway].route("get", key, self.now)
            if value:
                counters["local_hits"] += 1
                counters["cache_hits"] += 1
                return value
        redis_up = False
        if self.has_shared:
            counters["redis_get"] += 1
            try:
                value = self.redis.route("get", key, self.now, self.shared_capacity)
                redis_up = True
            except OSError:
                value = 0
                counters["redis_failed"] += 1
            if value:
                counters["redis_hits"] += 1
                counters["cache_hits"] += 1
                if self.has_local:
                    self.local[gateway].route("fill", key, self.now, value)
                return value
        counters["catalog_reads"] += 1
        value = self.generation.get(key, 1)
        if redis_up:
            counters["redis_fill"] += 1
            self.redis.route("fill", key, self.now, self.shared_capacity, value)
        if self.has_local:
            self.local[gateway].route("fill", key, self.now, value)
        return value

    def invoke(self, gateway, key):
        self.now += 1
        counters = Counter(invokes=1)
        first = self.candidate(gateway, key, counters)
        value = first
        # The modeled worker/storage commit checks (worker, epoch).
        # Each epoch identifies a unique pair: 1=A/1, 2=B/2, 3=A/3, 4=A/4.
        if owner(value) != owner(self.generation.get(key, 1)):
            counters["stale_rejections"] += 1
            if self.has_local:
                self.local[gateway].route("invalidate", key, self.now, value)
            if self.has_shared:
                counters["redis_invalidate"] += 1
                try:
                    self.redis.route("invalidate", key, self.now, self.shared_capacity, value)
                except OSError:
                    counters["redis_failed"] += 1
            value = self.candidate(gateway, key, counters)
        assert owner(value) == owner(self.generation.get(key, 1))
        counters["accepted"] += 1
        return first, value, counters


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    args.out.mkdir(parents=True, exist_ok=True)
    paths = [args.out / x for x in ("raw.csv.gz", "cases.csv", "environment.json")]
    if any(p.exists() for p in paths):
        raise SystemExit("use a new output directory")
    info = {"source": SOURCE, "platform": platform.platform(), "python": platform.python_version(),
            "redis_version": subprocess.check_output(["redis-server", "--version"], text=True).strip(),
            "seeds": SEEDS, "gateways": REPLICAS, "budget_entries": BUDGET, "logical_tick_ms": TICK_MS,
            "ttl_ticks": TTL, "calls_per_phase": CALLS, "driver_sha256": hashlib.sha256(Path(__file__).read_bytes()).hexdigest()}
    phases = (*PHASES[:3], "offline_move_probe", PHASES[3], "move_probe")
    columns = ["seed", "workload", "replicas", "mode", "phase"]
    with tempfile.TemporaryDirectory(prefix="duro-cache-", dir="/tmp") as tmp, paths[0].open("wb") as file, \
            gzip.GzipFile(fileobj=file, mode="wb", mtime=0) as compressed, \
            io.TextIOWrapper(compressed, encoding="utf-8", newline="") as raw, \
            paths[1].open("w", newline="") as totals:
        writer = csv.writer(raw)
        samples = csv.writer(totals, lineterminator="\n")
        writer.writerow([*columns, "tick", "gateway", "object", "first_epoch", "accepted_epoch", *COUNTERS])
        samples.writerow([*columns, *COUNTERS])
        redis = Redis(tmp)
        try:
            redis.start()
            for replicas in REPLICAS:
                for seed in SEEDS:
                    for workload in WORKLOADS:
                        # Same requests across alternatives, fresh draws in each phase.
                        traces = {phase: corpus(seed + 1009 * i, workload)
                                  for i, phase in enumerate(PHASES)}
                        for mode in MODES:
                            trial = Trial(mode, replicas, redis)
                            if trial.has_shared:
                                redis.call("FLUSHDB")
                            for phase in phases:
                                if phase == "gateway_restart":
                                    if mode.endswith("-restart") or mode.startswith("hybrid"):
                                        trial.local = [Local(trial.capacity) for _ in range(replicas)]
                                    if trial.has_shared:
                                        redis.close_client()
                                if mode.endswith("-outage"):
                                    if phase == "redis_off":
                                        redis.stop()
                                    if phase == "redis_back":
                                        redis.start()
                                counts = Counter()
                                move = phase.endswith("move_probe")
                                if move:
                                    # A fresh object visits every replica before and after each change.
                                    keys = [513 if phase == "offline_move_probe" else 512] * (4 * replicas)
                                else:
                                    keys = traces[phase]
                                events = len(keys)
                                for i, key in enumerate(keys):
                                    if move and i % replicas == 0:
                                        trial.generation[key] = 1 + i // replicas
                                    gw = i % replicas
                                    first, final, delta = trial.invoke(gw, key)
                                    counts.update(delta)
                                    ident = [seed, workload, replicas, mode, phase]
                                    writer.writerow([*ident, trial.now, gw, key, first, final,
                                                     *(delta[k] for k in COUNTERS)])
                                assert counts["accepted"] == events
                                if move:
                                    stale = 0 if mode == "catalog" else 3 if mode.startswith("redis") else 3 * replicas
                                    if mode == "redis-outage" and phase == "offline_move_probe":
                                        stale = 0
                                    assert counts["stale_rejections"] == stale
                                    if mode.startswith("hybrid") and phase == "move_probe":
                                        assert counts["catalog_reads"] == 4
                                if mode == "redis-outage" and phase == "redis_off":
                                    assert counts["catalog_reads"] == counts["redis_failed"] == events
                                if mode == "hybrid-outage" and phase == "redis_off":
                                    assert counts["redis_failed"] == counts["catalog_reads"]
                                    assert counts["local_hits"] + counts["catalog_reads"] == events
                                samples.writerow([*ident, *(counts[k] for k in COUNTERS)])
        finally:
            redis.stop()
    paths[2].write_text(json.dumps(info, indent=2) + "\n")


if __name__ == "__main__":
    main()
