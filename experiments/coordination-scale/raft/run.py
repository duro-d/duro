#!/usr/bin/env python3
"""Exercise the Duro API across graceful Raft leadership transfers."""
import argparse
import base64
import csv
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import runpy
import secrets
import subprocess
import sys
import tempfile
import time
import uuid

ROUTING = Path(__file__).resolve().parents[3] / "routing"
e2e = runpy.run_path(str(ROUTING / "e2e/run.py"))
request, expect, eventually = (e2e[name] for name in ("request", "expect", "eventually"))
LIMIT = 10000
NAMES = ["m1", "m2", "m3"]


def jsonfile(path, obj):
    path.write_text(json.dumps(obj, indent=2) + "\n")


def journal(path, obj):
    with path.open("a") as out:
        print(json.dumps(obj), file=out)


def create(obj):
    return dict(object_id=obj, type="quota", version="1", input={"limit": LIMIT},
                request_id="create-" + obj)


def run(out, tmp, stack):
    started_utc = datetime.now(timezone.utc).isoformat()
    started = time.monotonic_ns()

    def ms():
        return (time.monotonic_ns() - started) // 1000 / 1000

    def command(*args):
        return subprocess.check_output(args, text=True, cwd=ROUTING).strip()

    for name in ("router", "mock"):
        command("go", "build", "-o", tmp / name, "./cmd/" + name)

    image = e2e["ETCD"]
    tag = "duro-transfer-" + uuid.uuid4().hex[:12]
    net = command("docker", "network", "create", tag)
    stack.callback(command, "docker", "network", "rm", net)
    addresses = e2e["ports"](11)
    endpoints = ["http://" + addr for addr in addresses[:3]]
    state, wa, wb, admin = addresses[3:7]
    public = ["http://" + addr for addr in addresses[7:9]]
    private = ["http://" + addr for addr in addresses[9:11]]
    cluster = ",".join(n + "=http://" + n + ":2380" for n in NAMES)
    containers = []
    for i, n in enumerate(NAMES):
        container = command(
            "docker", "run", "--pull=never", "-d", "--name", tag + "-" + n,
            "--network", net, "--network-alias", n, "-p", addresses[i] + ":2379",
            image, "etcd", "--name", n, "--data-dir=/tmp/data",
            "--listen-client-urls=http://0.0.0.0:2379",
            "--advertise-client-urls=" + endpoints[i],
            "--listen-peer-urls=http://0.0.0.0:2380",
            "--initial-advertise-peer-urls=http://" + n + ":2380",
            "--initial-cluster=" + cluster, "--initial-cluster-token=" + tag,
            "--heartbeat-interval=100", "--election-timeout=1000")
        containers.append(container)
        stack.callback(command, "docker", "rm", "-fv", container)
    for endpoint in endpoints:
        eventually(lambda: request(endpoint + "/health")[0] == 200)

    def start(name, binary, *flags):
        log = stack.enter_context((out / (name + ".log")).open("w"))
        proc = subprocess.Popen([tmp / binary, *flags], env=env, stdout=log, stderr=log)
        stack.callback(e2e["stop"], proc)

    token = secrets.token_urlsafe()
    env = dict(os.environ, DURO_TOKEN=token, DURO_CONTROLLER_TOKEN=secrets.token_urlsafe())
    start("mock", "mock", "-state-listen", state, "-workers", "a=" + wa + ",b=" + wb,
          "-admin-listen", admin, "-etcd", ",".join(endpoints), "-lease", "9s")
    for i in range(2):
        start("router" + str(i), "router", "-listen", addresses[7+i],
              "-private-listen", addresses[9+i], "-state", state, "-etcd", ",".join(endpoints))
        eventually(lambda: request(public[i] + "/readyz")[0] == 204)

    def gauges():
        result = []
        for url in private:
            status, body = request(url + "/metrics")
            assert status == 200
            line, = [s for s in body.splitlines() if s.startswith("duro_routing_is_controller{")]
            result.append(int(line.split()[-1]))
        return result

    eventually(lambda: sum(gauges()) == 1)
    follower = gauges().index(0)
    bundle = (ROUTING / "e2e/fixtures/quota.js").read_bytes()
    packet = dict(bundle=base64.b64encode(bundle).decode(),
                  manifest=dict(type="quota", version="1", runtime="javascript-v8", format="esm",
                                methods=["spend", "getRemaining"], sha256=hashlib.sha256(bundle).hexdigest()))
    eventually(lambda: request(public[follower] + "/v1/registerType", packet, token)[0] == 200)
    expect(request(public[follower] + "/v1/create", create("q"), token))

    def status(i):
        return expect(request(endpoints[i] + "/v3/maintenance/status", {}))

    def roles():
        return [status(i) for i in range(3)]

    def snapshot(label):
        members = roles()
        kv = expect(request(endpoints[0] + "/v3/kv/range", {
            "key": base64.b64encode(b"/duro/controllers/").decode(),
            "range_end": base64.b64encode(b"/duro/controllers0").decode(),
            "sort_order": "ASCEND", "sort_target": "CREATE",
        }))
        assert len(kv["kvs"]) == 2, kv
        elected = kv["kvs"][0]
        address = base64.b64decode(elected["value"]).decode()
        leaders = gauges()
        owner = expect(request("http://" + admin + "/owner?object_id=q"))
        record = dict(label=label, ms=ms(), etcd=members, election=kv, gauges=leaders, owner=owner)
        journal(out / "snapshots.jsonl", record)
        assert leaders.count(1) == 1 and private[leaders.index(1)] == address
        leader, = {int(s["leader"]) for s in members}
        term, = {int(s["raftTerm"]) for s in members}
        return leader, term, dict(router=leaders.index(1), key=base64.b64decode(elected["key"]).decode(),
                                  term=int(elected["create_revision"]), lease=elected["lease"], **owner)

    jsonfile(out / "config.json", dict(
        git=command("git", "rev-parse", "HEAD"), go=command("go", "version"), python=sys.version,
        docker=command("docker", "version", "--format", "{{.Server.Version}}"), image=image,
        etcdctl=command("docker", "exec", containers[0], "etcdctl", "version"),
        started_utc=started_utc, endpoints=endpoints, public=public,
        private=private, policy="hrw", initial_remaining=LIMIT, heartbeat_ms=100,
        election_timeout_ms=1000, owner_ttl_s=9, seed=None, command=sys.argv))

    id_map = {int(s["header"]["member_id"]): i for i, s in enumerate(roles())}
    assert set(id_map.values()) == {0, 1, 2}
    leader, term, expected_control = snapshot("baseline")
    rows, operations = [], []

    def api(turn, index, attempt, op, payload, expected=200):
        begin = ms()
        try:
            code, body = request(public[index] + "/v1/" + op, payload, token)
            response = json.loads(body)
        except (OSError, ValueError) as error:
            code, response = 0, str(error)
        row = dict(turn=turn, start_ms=begin, end_ms=ms(), router=index, op=op, attempt=attempt,
                   object_id=payload["object_id"], request_id=payload.get("request_id"),
                   status=code, response=response)
        journal(out / "http.jsonl", row)
        operations.append(row)
        return response if code == expected else None

    sequence = 0

    def cycle(turn):
        nonlocal sequence
        sequence += 1
        obj = "q-" + str(sequence)
        debit = dict(object_id="q", method="spend", argument={"amount": 1}, request_id="spend-" + str(sequence))
        for op, payload, index in [("create", create(obj), follower), ("invoke", debit, sequence % 2)]:
            first = api(turn, index, "first", op, payload)
            replay = api(turn, 1-index, "replay", op, payload)
            if replay is None:
                replay = api(turn, index, "retry", op, payload)
            assert replay is not None and (first is None or replay == first), (op, sequence)
            if op == "invoke":
                assert replay["result"]["remaining"] == LIMIT - sequence
            else:
                assert replay["object_id"] == obj
        readback(turn, sequence % 2, obj, LIMIT)
        readback(turn, 1-sequence % 2, "q", LIMIT-sequence)

    def readback(turn, index, obj, value):
        payload = dict(object_id=obj)
        reply = api(turn, index, "readback", "read", payload)
        if reply is None:
            reply = api(turn, 1-index, "retry", "read", payload)
        assert reply["kv"]["remaining"] == value

    cycle(0)
    for turn in (1, 2, 3):
        cycle(turn)
        source = id_map[leader]
        target = (source + 1) % 3
        target_id = next(k for k, v in id_map.items() if v == target)
        args = ["docker", "exec", containers[source], "etcdctl", "--endpoints=127.0.0.1:2379",
                "--command-timeout=5s", "move-leader", format(target_id, "x")]
        def move():
            begin = ms()
            proc = subprocess.run(args, text=True, capture_output=True, timeout=15)
            cmd = dict(start_ms=begin, end_ms=ms(), rc=proc.returncode, argv=args,
                       stdout=proc.stdout.strip(), stderr=proc.stderr.strip())
            journal(out / "transfers.jsonl", dict(turn=turn, **cmd))
            return cmd

        probes = []
        def probe():
            begin = ms()
            try:
                reply = status(source)
                observation = dict(leader=hex(int(reply.get("leader", 0))),
                                   term=int(reply["raftTerm"]), response=reply)
            except (OSError, ValueError, AssertionError) as error:
                observation = dict(error=str(error))
            row = dict(turn=turn, endpoint=NAMES[source], start_ms=begin, end_ms=ms(), **observation)
            probes.append(row)
            journal(out / "probes.jsonl", row)

        probe()
        with ThreadPoolExecutor(1) as pool:
            transfer = pool.submit(move)
            while not transfer.done():
                cycle(turn)
                probe()
            cmd = transfer.result()
        assert cmd["rc"] == 0, cmd
        probe()
        first_new = next(p for p in probes if p.get("leader") == hex(target_id))
        last_old = next(p for p in reversed(probes) if p.get("leader") == hex(leader)
                        and p["end_ms"] <= first_new["start_ms"])
        cycle(turn)
        new, new_term, control = snapshot("after-" + str(turn))
        assert new == target_id and new_term > term and control == expected_control
        window = [r for r in operations if cmd["start_ms"] <= r["start_ms"] and r["end_ms"] <= cmd["end_ms"]]
        counts = {op: sum(r["op"] == op and r["status"] == 200 for r in window)
                  for op in ("create", "invoke", "read")}
        assert all(counts.values()), (turn, counts)
        rows.append(dict(turn=turn, source=NAMES[source], source_id=hex(leader),
                         target=NAMES[target], target_id=hex(new), raft_term_before=term,
                         raft_term_after=new_term, controller=control["router"],
                         controller_term=control["term"], owner=control["worker_id"], epoch=control["epoch"],
                         command_ms=round(cmd["end_ms"]-cmd["start_ms"], 3),
                         old_start_ms=last_old["start_ms"], new_end_ms=first_new["end_ms"], **counts))
        leader, term = new, new_term

    for idx in (0, 1):
        final = api(4, idx, "final", "read", dict(object_id="q"))
        assert final["kv"]["remaining"] == LIMIT-sequence
    elections = [json.loads(s) for i in (0, 1) for s in (out / f"router{i}.log").read_text().splitlines()
                 if s.startswith("{") and json.loads(s).get("msg") == "controller elected"]
    assert len(elections) == 1 and elections[0]["term"] == expected_control["term"]
    with (out / "transfers.csv").open("w") as f:
        writer = csv.DictWriter(f, fieldnames=rows[0])
        writer.writeheader()
        writer.writerows(rows)
    jsonfile(out / "result.json", dict(controller=expected_control, elections=elections,
             unique_invokes=sequence, unique_new_objects=sequence, remaining=LIMIT-sequence,
             http_attempts=len(operations), http_non200=sum(r["status"] != 200 for r in operations)))


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("output", type=Path, help="new directory for observations")
    output = parser.parse_args().output.resolve()
    output.mkdir(parents=True, exist_ok=False)
    with tempfile.TemporaryDirectory(prefix="duro-raft-") as directory, ExitStack() as stack:
        run(output, Path(directory), stack)
