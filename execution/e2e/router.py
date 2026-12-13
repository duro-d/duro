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
    launch("state", [args.bin_dir / "state-stand"], DURO_STAND_LISTEN=state, DURO_STAND_LEASE_S="9")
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
    launch("router", [router, "-listen", public, "-private-listen", admin, "-state", state,
                      "-etcd", pg, "-policy", args.policy],
           DURO_TOKEN=token, DURO_CONTROLLER_TOKEN=private)
    eventually(lambda: request(base + "/readyz")[0] == 204)
    eventually(lambda: f'duro_routing_is_controller{{policy="{args.policy}"}} 1'
               in request(control + "/metrics")[1])
    mark("ready", policy=args.policy, workers=list(workers), etcd=ETCD)
    expect(request(base + "/v1/read", {"object_id": "q"}), 401, "UNAUTHORIZED")

    for pkt in [
        package("quota", ["spend", "getRemaining"]),
        package("auction", ["bid", "close", "getSummary"]),
        package("loop", ["spin"], b'export function init(){}; export const methods={async spin(ctx){await ctx.storage.put("x",1);for(;;){}}};'),
    ]:
        eventually(lambda: api("registerType", pkt)[0] == 200)
    invalid = package("bad", [], b"export function init() {}")
    expect(api("registerType", invalid), 400, "INVALID_ARGUMENT")
    expect(api("create", dict(object_id="t", type="loop", version="1", request_id="new-t", input=None)))
    expect(invoke("t", "spin", None, "timeout"), 504, "EXECUTION_TIMEOUT")
    assert not expect(api("read", {"object_id": "t"}))["kv"]
    mark("registration, validation and timeout")

    create = dict(object_id="q", type="quota", version="1", input={"limit": 10}, request_id="new-q")
    with ThreadPoolExecutor(4) as pool:
        results = list(pool.map(lambda _: expect(api("create", create)), range(2)))
        assert results[0] == results[1]
        spends = list(pool.map(lambda _: expect(spend("same")), range(4)))
        assert all(r["result"] == {"remaining": 9} for r in spends)
    expect(spend("same", 2), 409, "REQUEST_ID_CONFLICT")
    expect(spend("denied", 30), 422, "DOMAIN_REJECTED")
    assert expect(api("read", {"object_id": "q"}))["kv"] == {"remaining": 9}
    mark("concurrent quota, replay, conflict and rejection")

    expect(api("create", dict(object_id="a", type="auction", version="1", request_id="new-a", input={"startPrice": 1})))
    assert expect(invoke("a", "bid", {"bidder": "private-bidder", "amount": 6}, "bid"))["result"]["price"] == 6
    expect(invoke("a", "close", None, "end"))
    expect(invoke("a", "bid", {"bidder": "late", "amount": 10}, "late"), 422, "DOMAIN_REJECTED")
    assert expect(api("read", {"object_id": "a"}))["kv"]["auction"]["closed"]
    mark("auction")

    def owner(rid):
        return eventually(lambda: successful_owner(logs / "router.log", "q", rid))

    source, epoch = owner("same")
    target = next(w for w in workers if w != source)
    eventually(lambda: request(control + "/admin/move", {"object_id": "q", "target": target}, private)[0] == 204)
    assert expect(spend("moved"))["result"] == {"remaining": 8}
    current, next_epoch = owner("moved")
    assert current == target and next_epoch > epoch
    mark("manual move", previous=source, current=target, epoch=next_epoch)
    for worker_id, (name, _, address) in workers.items():
        metrics = request("http://" + address + "/metrics")[1]
        assert "duro_worker_stage_seconds" in metrics and worker_id not in metrics
        assert 'object_id="' not in metrics and 'request_id="' not in metrics
        (logs / (name + ".prom")).write_text(metrics)

    victim = workers[target][1]
    lost = time.monotonic()
    victim.kill()
    victim.wait()
    assert expect(api("read", {"object_id": "q"}))["kv"]["remaining"] == 8

    def recover():
        status, data = spend("after-loss")
        if status == 503:
            return False
        return expect((status, data))["result"] == {"remaining": 7}

    eventually(recover, timeout=35)
    recovered = time.monotonic() - lost
    again, final_epoch = owner("after-loss")
    assert again == source and final_epoch > next_epoch
    assert expect(spend("same"))["result"] == {"remaining": 9}
    assert expect(api("read", {"object_id": "q"}))["kv"]["remaining"] == 7
    mark("process loss and confirmed mutation on the stand", worker=again, epoch=final_epoch,
         elapsed_since_kill_s=round(recovered, 3))
    for name, _, _ in workers.values():
        log = (logs / (name + ".log")).read_bytes()
        assert all(value.encode() not in log for value in [private, token, "private-bidder"])
        assert any(row.get("operation") == "activate" for row in rows(name))


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--policy", choices=["hrw", "load"], default="hrw")
    parser.add_argument("--bin-dir", type=Path, default=ROOT / "execution/target/debug")
    parser.add_argument("--artifacts", type=Path, default=ROOT / "execution/results")
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix="duro-worker-") as directory, ExitStack() as resources:
        exercise(args, Path(directory), resources)


if __name__ == "__main__":
    main()
