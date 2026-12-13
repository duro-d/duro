#!/usr/bin/env python3
"""Exercise the existing HTTP gateway, etcd and two independent Rust workers."""

import argparse
import base64
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
import hashlib
import json
import os
from pathlib import Path
import secrets
import subprocess
import sys
import tempfile
import threading
import time
import uuid

ROOT = Path(__file__).resolve().parents[2]
sys.dont_write_bytecode = True
sys.path.insert(0, str(ROOT))
# Use the gateway's pinned etcd image and HTTP conventions unchanged.
from routing.e2e.run import ETCD, eventually, expect, ports, request, stop


def package(kind, methods, source=None):
    if source is None:
        source = (ROOT / "routing/e2e/fixtures" / (kind + ".js")).read_bytes()
    return {
        "manifest": {
            "type": kind, "version": "1", "runtime": "javascript-v8",
            "format": "esm", "methods": methods,
            "sha256": hashlib.sha256(source).hexdigest(),
        },
        "bundle": base64.b64encode(source).decode(),
    }


def records(path):
    # A running process may have written only part of its last UTF-8 character
    # or JSON record. Keep complete records strict, ignore the unfinished tail.
    *complete, _ = path.read_bytes().split(b"\n")
    return [json.loads(line) for line in complete if line]


def successful_owner(path, ident, rid):
    for row in reversed(records(path)):
        if (row.get("operation") == "invoke" and row.get("object_id") == ident
                and row.get("request_id") == rid and row.get("code") == "OK"
                and row.get("worker_id") and row.get("epoch", 0) > 0):
            return row["worker_id"], row["epoch"]
    return None


def exercise(args, temp, resources):
    logs = args.artifacts / args.policy
    logs.mkdir(parents=True, exist_ok=True)
    router = temp / "router"
    subprocess.run(["go", "build", "-o", router, "./cmd/router"], cwd=ROOT / "routing", check=True)
    token, private = secrets.token_urlsafe(), secrets.token_urlsafe()
    pg, state, public, admin, a, b, ma, mb = ports(8)
    base = "http://" + public
    control = "http://" + admin
    start = time.monotonic()
    events = []

    def mark(name, **details):
        events.append(dict(scenario=name, elapsed_s=round(time.monotonic() - start, 3), **details))
        print(json.dumps(events[-1]), flush=True)
        (logs / "scenarios.json").write_text(json.dumps(events, indent=2) + "\n")

    def launch(name, command, **env):
        stream = resources.enter_context((logs / (name + ".log")).open("w"))
        proc = subprocess.Popen(command, stdout=stream, stderr=subprocess.STDOUT, env={**os.environ, **env})
        resources.callback(stop, proc)
        return proc

    def rows(name):
        return records(logs / (name + ".log"))

    def api(operation, body):
        return request(base + "/v1/" + operation, body, token)

    def invoke(ident, method, data, rid):
        return api("invoke", dict(object_id=ident, method=method, argument=data, request_id=rid))

    def spend(rid, amount=1):
        return invoke("q", "spend", {"amount": amount}, rid)

    etcd = "duro-worker-" + uuid.uuid4().hex
    subprocess.run([
        "docker", "run", "--detach", "--name", etcd, "-p", pg + ":2379", ETCD,
        "/usr/local/bin/etcd", "--name=default", "--data-dir=/tmp/duro-etcd",
        "--listen-client-urls=http://0.0.0.0:2379",
        "--advertise-client-urls=http://127.0.0.1:2379",
    ], check=True, stdout=subprocess.DEVNULL)
    resources.callback(subprocess.run, ["docker", "rm", "-f", etcd], stdout=subprocess.DEVNULL)
    eventually(lambda: request("http://" + pg + "/health")[0] == 200)
    if args.state:
        state = args.state
    else:
        launch("state", [args.bin_dir / "state-stand"], DURO_STAND_LISTEN=state, DURO_STAND_LEASE_S="9")
    observer = None
    if args.observe:
        from execution.observability.live import Observer
        observer = Observer(resources, temp, [ma, mb])
        ma, mb = observer.addresses
    workers = {}
    for name, addr, metrics in [("one", a, ma), ("two", b, mb)]:
        proc = launch(
            name, [args.bin_dir / "duro-worker"], DURO_LISTEN=addr, DURO_METRICS=metrics,
            DURO_STATE="http://" + state, DURO_ETCD=pg, DURO_ADVERTISE=addr,
        )
        eventually(lambda: request("http://" + metrics + "/readyz")[0] == 200)
        worker_id = next(r["worker_id"] for r in rows(name) if r.get("operation") == "start")
        workers[worker_id] = (name, proc, metrics)
    assert len(workers) == 2
    if observer:
        observer.wait_ready()
        # Interrupt discovery before starting any controller or object lease.
        subprocess.run(["docker", "stop", "-t", "3", etcd], check=True)
        for name, _, address in workers.values():
            eventually(lambda: request("http://" + address + "/readyz")[0] == 503)
            assert request("http://" + address + "/healthz")[0] == 200
            eventually(lambda: any(r.get("operation") == "readiness" and r["storage"]
                                   and not r["registry"] for r in rows(name)))
        subprocess.run(["docker", "start", etcd], check=True)
        for _, _, address in workers.values():
            eventually(lambda: request("http://" + address + "/readyz")[0] == 200, timeout=30)
        mark("discovery loss and re-registration")
    gateway = launch("router", [router, "-listen", public, "-private-listen", admin, "-state", state,
                                "-etcd", pg, "-policy", args.policy],
                     DURO_TOKEN=token, DURO_CONTROLLER_TOKEN=private)
    eventually(lambda: request(base + "/readyz")[0] == 204)
    eventually(lambda: f'duro_routing_is_controller{{policy="{args.policy}"}} 1'
               in request(control + "/metrics")[1])
    mark("ready", policy=args.policy, workers=list(workers), etcd=ETCD,
         v8=rows("one")[0]["v8"], config=rows("one")[0]["config"],
         state="external" if args.state else "stand")
    expect(request(base + "/v1/read", {"object_id": "q"}), 401, "UNAUTHORIZED")
    expect(api("describe", {"object_id": "q"}), 404, "NOT_FOUND")

    for pkt in [
        package("quota", ["spend", "getRemaining"]),
        package("auction", ["bid", "close", "getSummary"]),
        package("loop", ["spin"], b'export function init(){}; export const methods={async spin(ctx){await ctx.storage.put("x",1);for(;;){}}};'),
    ]:
        eventually(lambda: api("registerType", pkt)[0] == 200)
    invalid = package("bad", [], b"export function init() {}")
    expect(api("registerType", invalid), 400, "INVALID_ARGUMENT")
    # A failed validation must not occupy the (type, version) pair.
    corrected = package("bad", [], b"export function init(){};export const methods={};")
    expect(api("registerType", corrected))
    rejected = dict(object_id="unpublished", type="quota", version="1", request_id="no", input={"limit": -1})
    for _ in range(2):
        expect(api("create", rejected), 422, "DOMAIN_REJECTED")
        expect(api("describe", {"object_id": "unpublished"}), 404, "NOT_FOUND")
        expect(api("read", {"object_id": "unpublished"}), 404, "NOT_FOUND")
    repeated = package("quota", ["spend", "getRemaining"])
    expect(api("registerType", repeated))
    changed = package("quota", [], b"export function init(){};export const methods={};")
    expect(api("registerType", changed), 409, "CODE_VERSION_CONFLICT")
    expect(api("create", dict(object_id="t", type="loop", version="1", request_id="new-t", input=None)))
    if observer:
        # Two scrapes of the loaded runtime before generating the transfer.
        eventually(lambda: len(observer.query(
            'count_over_time(duro_worker_stage_seconds_count{job="duro-worker",stage="js"}[30s]) >= 2')) > 0)
    expect(invoke("t", "spin", None, "timeout"), 504, "EXECUTION_TIMEOUT")
    assert not expect(api("read", {"object_id": "t"}))["kv"]
    mark("registration, validation and timeout")

    count = 96
    create = dict(object_id="q", type="quota", version="1", input={"limit": 10 + count}, request_id="new-q")
    with ThreadPoolExecutor(4) as pool:
        results = list(pool.map(lambda _: expect(api("create", create)), range(2)))
        assert results[0] == results[1]
        spends = list(pool.map(lambda _: expect(spend("same")), range(4)))
        assert all(r["result"] == {"remaining": 9 + count} for r in spends)
    expect(api("create", {**create, "request_id": "different"}), 409, "OBJECT_ALREADY_EXISTS")
    changed["manifest"]["version"] = "2"
    expect(api("registerType", changed))
    description = expect(api("describe", {"object_id": "q"}))
    assert description == dict(object_id="q", type="quota", version="1", methods=["spend", "getRemaining"])
    expect(invoke("q", "missing", None, "unknown"), 404, "NOT_FOUND")
    expect(invoke("q", "getRemaining", None, "new-q"), 409, "REQUEST_ID_CONFLICT")
    snapshot = expect(invoke("q", "getRemaining", None, "old-read"))["result"]
    assert snapshot == {"remaining": 9 + count}
    expect(spend("same", 2), 409, "REQUEST_ID_CONFLICT")
    expect(spend("denied", 300), 422, "DOMAIN_REJECTED")
    assert expect(api("read", {"object_id": "q"}))["kv"] == {"remaining": 9 + count}
    mark("concurrent quota, replay, conflict and rejection")

    expect(api("create", dict(object_id="a", type="auction", version="1", request_id="new-a", input={"startPrice": 1})))
    assert expect(invoke("a", "bid", {"bidder": "private-bidder", "amount": 6}, "bid"))["result"]["price"] == 6
    expect(invoke("a", "close", None, "end"))
    expect(invoke("a", "bid", {"bidder": "late", "amount": 10}, "late"), 422, "DOMAIN_REJECTED")
    assert expect(api("read", {"object_id": "a"}))["kv"]["auction"]["closed"]
    mark("auction")

    def owner(rid):
        worker, generation = eventually(lambda: successful_owner(logs / "router.log", "q", rid))
        eventually(lambda: any(
            row.get("operation") == "invoke" and row.get("object_id") == "q"
            and row["request_id"] == rid and row["worker_id"] == worker
            and row["epoch"] == generation and row["result"] == "OK" and row["duration_ms"] >= 0
            for row in rows(workers[worker][0])))
        return worker, generation

    def transition(previous, current, generation):
        entry = eventually(lambda: next((
            row for row in rows("router")
            if row.get("object_id") == "q" and row.get("epoch") == generation
            and row.get("source") == previous and row.get("target") == current
            and row.get("status") == "OK" and row.get("reason") and row.get("duration_ms", -1) >= 0
        ), None))
        ident = entry["transition_id"]
        eventually(lambda: any(
            row.get("operation") == "activate" and row["object_id"] == "q"
            and row["transition_id"] == ident and row["epoch"] == generation and row["result"] == "OK"
            for row in rows(workers[current][0])))
        return dict(transition_id=ident, reason=entry["reason"])

    source, epoch = owner("same")
    target = next(w for w in workers if w != source)

    def loaded_bytes():
        metrics = request("http://" + workers[target][2] + "/metrics")[1]
        prefix = 'duro_worker_loaded_bytes_total{kind="kv"} '
        return next((int(float(line[len(prefix):])) for line in metrics.splitlines()
                     if line.startswith(prefix)), 0)

    active = threading.Event()

    def during_move(i):
        begin = time.monotonic()
        retries = 0

        def attempt():
            nonlocal retries
            response = spend(f"stream-{i}")
            if response[0] == 503:
                assert json.loads(response[1])["code"] in ("OVERLOADED", "UNAVAILABLE")
                retries += 1
                return None
            return expect(response)["result"]

        value = eventually(attempt, timeout=30)
        active.set()
        return dict(id=i, remaining=value["remaining"], retries=retries,
                    start_ms=round((begin-start)*1000, 3), end_ms=round((time.monotonic()-start)*1000, 3))

    before_bytes = loaded_bytes()
    with ThreadPoolExecutor(8) as pool:
        inflight = [pool.submit(during_move, i) for i in range(count)]
        assert active.wait(10)
        move_start = time.monotonic()
        eventually(lambda: request(control + "/admin/move", {"object_id": "q", "target": target}, private)[0] == 204)
        move_end = time.monotonic()
        attempts = [call.result() for call in inflight]
    overlap = sum(row["start_ms"] < (move_end-start)*1000 and row["end_ms"] > (move_start-start)*1000
                  for row in attempts)
    assert overlap > 0
    assert sorted(row["remaining"] for row in attempts) == list(range(9, 9 + count))
    assert expect(spend("stream-0"))["result"]["remaining"] == attempts[0]["remaining"]
    assert expect(api("describe", {"object_id": "q"})) == description
    (logs / "transfer.json").write_text(json.dumps(attempts, indent=2) + "\n")
    ends = sorted(row["end_ms"] for row in attempts)
    latencies = sorted(row["end_ms"] - row["start_ms"] for row in attempts)
    loaded = loaded_bytes() - before_bytes
    assert loaded > 0
    assert expect(spend("moved"))["result"] == {"remaining": 8}
    current, next_epoch = owner("moved")
    assert current == target and next_epoch > epoch
    manual = transition(source, target, next_epoch)
    assert any(row.get("operation") == "transfer" and row["object_id"] == "q"
               and row["transition_id"] == manual["transition_id"] and row["epoch"] == epoch
               and row["source_worker_id"] == source and row["target_worker_id"] == target
               and row["result"] == "DRAIN_PHASE_DRAINED" for row in rows(workers[source][0]))
    mark("manual move", previous=source, current=target, epoch=next_epoch,
         calls=count, overlapping_calls=overlap, retries=sum(row["retries"] for row in attempts),
         move_ms=round((move_end-move_start)*1000, 3),
         max_success_gap_ms=round(max(b-a for a,b in zip(ends,ends[1:])), 3),
         p95_ms=round(latencies[(95*count+99)//100-1], 3),
         p99_ms=round(latencies[(99*count+99)//100-1], 3), target_kv_bytes=loaded, **manual)
    for worker_id, (name, _, address) in workers.items():
        metrics = request("http://" + address + "/metrics")[1]
        assert "duro_worker_stage_seconds" in metrics and worker_id not in metrics
        assert 'object_id="' not in metrics and 'request_id="' not in metrics
        (logs / (name + ".prom")).write_text(metrics)
    if observer:
        mark("live dashboard", **observer.check(logs))

    victim = workers[target][1]
    lost = time.monotonic()
    victim.kill()
    victim.wait()
    assert expect(api("read", {"object_id": "q"}))["kv"]["remaining"] == 8
    assert expect(api("describe", {"object_id": "q"})) == description

    def recover():
        status, data = spend("after-loss")
        if status == 503:
            return False
        return expect((status, data))["result"] == {"remaining": 7}

    eventually(recover, timeout=35)
    recovered = time.monotonic() - lost
    again, final_epoch = owner("after-loss")
    assert again == source and final_epoch > next_epoch
    assert expect(spend("same"))["result"] == {"remaining": 9 + count}
    assert expect(invoke("q", "getRemaining", None, "old-read"))["result"] == snapshot
    assert expect(invoke("q", "getRemaining", None, "fresh-read"))["result"] == {"remaining": 7}
    expect(spend("denied", 300), 422, "DOMAIN_REJECTED")
    assert expect(api("describe", {"object_id": "q"})) == description
    assert expect(api("read", {"object_id": "q"}))["kv"]["remaining"] == 7
    mark("process loss and confirmed mutation", worker=again, epoch=final_epoch,
         elapsed_since_kill_s=round(recovered, 3), **transition(target, again, final_epoch))
    if observer:
        observer.check_recovery(workers[again][2], workers[target][2])
        mark("Prometheus observed worker loss and reactivation")
    stop(gateway)
    survivor = workers[again][1]
    stop(survivor)
    assert survivor.returncode == 0
    assert rows(workers[again][0])[-1]["operation"] == "stop"
    for name, _, _ in workers.values():
        log = (logs / (name + ".log")).read_bytes()
        assert all(value.encode() not in log for value in [private, token, "private-bidder"])
        assert any(row.get("operation") == "activate" for row in rows(name))


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--policy", choices=["hrw", "load"], default="hrw")
    parser.add_argument("--state", metavar="HOST:PORT",
                        help="external gRPC endpoint with a fresh, isolated test database and controller term")
    parser.add_argument("--observe", action="store_true", help="check the live Grafana dashboard on Linux Docker Engine")
    parser.add_argument("--bin-dir", type=Path, default=ROOT / "execution/target/debug")
    parser.add_argument("--artifacts", type=Path, default=ROOT / "execution/results")
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix="duro-worker-") as directory, ExitStack() as resources:
        exercise(args, Path(directory), resources)


if __name__ == "__main__":
    main()
