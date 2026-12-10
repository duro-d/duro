#!/usr/bin/env python3
"""Check request identity, quota debits and aggregation across application processes."""

import argparse
from collections import Counter
import json
import math
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer


CLIENTS, CAP, OBJECTS = 19, 17, 13
CYCLES, PERIOD_MS = 2, 760
INITIAL = 100
TOKEN = "fixture-test"
LAUNCHER = Path(__file__).with_name("services.py")


def load(path):
    return json.loads(path.read_text())


class Quota(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, fmt, *args):
        pass

    def do_POST(self):
        request = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        obj = request["object_id"]
        if (self.path != "/v1/invoke" or self.headers.get("Authorization") != "Bearer " + TOKEN
                or request["method"] != "spend" or request["argument"] != {"amount": 1}
                or obj not in self.server.balances):
            self.send_error(400)
            return
        # Apply every wire call. A repeated spend therefore shows up in both
        # the request history and the final balance.
        with self.server.lock:
            self.server.history.append((request["request_id"], obj))
            self.server.balances[obj] -= 1
            remaining = self.server.balances[obj]
        body = json.dumps({"result": {"remaining": remaining}}).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)


def verify_aggregate(dest, summary, shards):
    for prefix in ("", "schedule_", "lag_", "success_", "error_", "window_success_", "window_error_"):
        key = prefix + "histogram_ns"
        merged = sum((Counter(s[key]) for s in shards), Counter())
        assert merged == summary[key], key
        observations = sorted(int(upper) for upper, n in merged.items() for _ in range(n))
        assert summary[prefix + "sample_count"] == len(observations)
        for q in (50, 95, 99):
            expected = observations[math.ceil(q * len(observations) / 100) - 1] if observations else 0
            assert summary[f"{prefix}p{q}_ms"] == expected / 1e6, (key, q)

    by_second = {}
    for path in sorted(dest.glob("services/s*/seconds.json")):
        for sample in load(path):
            second = sample.pop("second")
            by_second.setdefault(second, Counter()).update(sample)
    assert load(dest / "seconds.json") == [
        dict(by_second[i], second=i) for i in range(len(by_second))
    ]
    for field in ("peak_inflight", "peak_tcp_connections", "tcp_connections_opened", "ok_in_window"):
        assert summary[field] == sum(s[field] for s in shards), field


def measure(binary, count, dest):
    with ThreadingHTTPServer(("127.0.0.1", 0), Quota) as server:
        server.lock = threading.Lock()
        server.history = []
        server.balances = {f"q{i}": INITIAL for i in range(OBJECTS)}
        thread = threading.Thread(target=server.serve_forever)
        thread.start()
        try:
            subprocess.run([
                sys.executable, str(LAUNCHER), "--bin", str(binary), "--services", str(count),
                "--lead-ms", "250", "--", "-mode", "open", "-url", f"http://127.0.0.1:{server.server_port}",
                "-profile", "spread", "-clients", str(CLIENTS), "-cap", str(CAP), "-objects", str(OBJECTS),
                "-seed", "123", "-prefix", "matched", "-period", f"{PERIOD_MS}ms",
                "-duration", f"{CYCLES * PERIOD_MS}ms", "-max-lag", "300ms", "-out", str(dest),
            ], env={**os.environ, "DURO_TOKEN": TOKEN}, check=True, timeout=90)
        finally:
            server.shutdown()
            thread.join()

    total = CLIENTS * CYCLES
    receipts = dict(server.history)
    assert len(server.history) == len(receipts) == total, "duplicate or missing wire calls"
    assert receipts.keys() == {f"matched-{i}" for i in range(total)}
    summary = load(dest / "summary.json")
    assert summary["scheduled"] == summary["sent"] == summary["ok"] == total
    assert summary["dropped"] == summary["errors"] == 0
    assert summary["unique_scheduled"] == summary["unique_sent"] == summary["unique_ok"] == CLIENTS
    assert summary["object_ok"] == Counter(receipts.values())
    for obj, balance in server.balances.items():
        assert INITIAL - balance == summary["object_ok"].get(obj, 0), obj

    shards = [load(p) for p in sorted(dest.glob("services/s*/summary.json"))]
    assert len(shards) == summary["services"] == count
    pids = load(dest / "services" / "pids.json")
    assert len(set(pids.values())) == count
    assert sum(s["cap"] for s in shards) == summary["cap"] == CAP
    assert summary["peak_aggregation"] == ("exact" if count == 1 else "sum_of_service_peaks_upper_bound")
    assert 0 < summary["peak_tcp_connections"] <= CAP < summary["unique_ok"]
    start = load(dest / "services" / "start-at-unix-ns.json")
    assert all(s["start_at_unix_ns"] == start == summary["start_at_unix_ns"] for s in shards)
    for i, shard in enumerate(shards):
        local = len(range(i, CLIENTS, count))
        assert shard["shard_index"] == i and shard["global_clients"] == CLIENTS
        assert shard["clients"] == shard["unique_ok"] == local
        assert shard["scheduled"] == shard["ok"] == CYCLES * local
        expected_objects = Counter(receipts[f"matched-{s}"] for s in range(total) if (s % CLIENTS) % count == i)
        assert shard["object_ok"] == expected_objects, i
    verify_aggregate(dest, summary, shards)
    return receipts


if __name__ == "__main__":
    if not __debug__:
        raise SystemExit("run without -O so assertions check the measurements")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bin", required=True, type=Path, help="compiled loadgen binary")
    args = parser.parse_args()
    with tempfile.TemporaryDirectory() as temp:
        reference = measure(args.bin.resolve(), 1, Path(temp) / "k1")
        for services in (4, 16):
            receipts = measure(args.bin.resolve(), services, Path(temp) / f"k{services}")
            assert reference == receipts, f"request IDs or target objects differ with {services} processes"
    print(f"1, 4 and 16 processes issued the same {CLIENTS * CYCLES} unit spends")
