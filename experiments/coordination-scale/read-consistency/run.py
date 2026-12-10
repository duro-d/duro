#!/usr/bin/env python3
"""Compare single-endpoint Range reads on each side of an etcd partition."""
import argparse
import base64
from contextlib import ExitStack
import csv
from datetime import datetime, timezone
import json
from pathlib import Path
import subprocess
import sys
import time
import uuid

IMAGE = "quay.io/coreos/etcd:v3.6.5@sha256:3397341272b9e0a6f44d7e3fc7c321c6efe6cbe82ce866b9b01d0c704bfc5bf3"
NODES = ["m1", "m2", "m3"]
DEADLINE = "2s"


def run(output):
    output.mkdir(parents=True, exist_ok=False)
    rows = []

    def docker(*args, check=True):
        utc = datetime.now(timezone.utc).isoformat()
        start = time.monotonic()
        result = subprocess.run(["docker", *args], text=True, capture_output=True, timeout=30)
        with (output / "commands.jsonl").open("a") as out:
            event = dict(utc=utc, argv=result.args, rc=result.returncode, stdout=result.stdout,
                         stderr=result.stderr, elapsed_ms=round((time.monotonic()-start)*1000, 3))
            print(json.dumps(event), file=out)
        if check:
            result.check_returncode()
        return event

    def trial(series, stack):
        tag = "duro-read-" + uuid.uuid4().hex[:12]
        network = docker("network", "create", "--internal", tag)["stdout"].strip()
        stack.callback(docker, "network", "rm", network)
        members = {}
        cluster = ",".join(n + "=http://" + n + ":2380" for n in NODES)
        for n in NODES:
            container = docker("run", "--pull=never", "-d", "--network", network,
                               "--network-alias", n, "--name", tag + "-" + n, IMAGE, "etcd",
                               "--name", n, "--data-dir=/tmp/data",
                               "--listen-client-urls=http://127.0.0.1:2379",
                               "--advertise-client-urls=http://127.0.0.1:2379",
                               "--listen-peer-urls=http://0.0.0.0:2380",
                               "--initial-advertise-peer-urls=http://" + n + ":2380",
                               "--initial-cluster=" + cluster, "--initial-cluster-token=" + tag,
                               "--heartbeat-interval=100", "--election-timeout=1000")["stdout"].strip()
            members[n] = container
            stack.callback(docker, "rm", "-fv", container)

        def ctl(n, *args, check=True):
            return docker("exec", members[n], "etcdctl", "--endpoints=127.0.0.1:2379",
                          "--command-timeout=" + DEADLINE, *args, check=check)

        for n in NODES:
            for _ in range(10):
                if ctl(n, "endpoint", "health", check=False)["rc"] == 0:
                    break
            else:
                raise RuntimeError(f"No quorum through {n}")
        statuses = {n: json.loads(ctl(n, "endpoint", "status", "-w", "json")["stdout"])[0]["Status"]
                    for n in NODES}
        leader_id, = {s["leader"] for s in statuses.values()}
        leader, = [n for n, s in statuses.items() if s["header"]["member_id"] == leader_id]
        followers = [n for n in NODES if n != leader]
        isolated = followers[(series - 1) % 2]
        key = "/lab/consistency/" + str(series)

        def put(value):
            res = ctl(leader, "put", key, value, "-w", "json")
            return json.loads(res["stdout"])["header"]["revision"]

        def read(node, phase, mode):
            args = ["get", key, "-w", "json"]
            if mode == "serializable":
                args.append("--consistency=s")
            event = ctl(node, *args, check=False)
            row = dict(series=series, phase=phase, node=node, member_id=hex(statuses[node]["header"]["member_id"]),
                       isolated=isolated, key=key, mode=mode, rc=event["rc"], elapsed_ms=event["elapsed_ms"],
                       value=None, mod_revision=None, error=None)
            if event["rc"] == 0:
                record, = json.loads(event["stdout"])["kvs"]
                row.update(value=base64.b64decode(record["value"]).decode(), mod_revision=record["mod_revision"])
            else:
                row["error"] = event["stderr"].strip().splitlines()[-1]
            rows.append(row)
            return row

        def check_read(node, phase, mode, value, revision, wait=False):
            end = time.monotonic() + 15
            while True:
                obs = read(node, phase, mode)
                if (obs["rc"], obs["value"], obs["mod_revision"]) == (0, value, revision):
                    return
                if not wait or time.monotonic() >= end:
                    raise AssertionError(obs)
                time.sleep(0.1)

        rev1 = put("v1")
        for n in NODES:
            check_read(n, "before", "serializable", "v1", rev1, wait=True)
        docker("network", "disconnect", network, members[isolated])
        rev2 = put("v2")
        assert rev2 > rev1
        check_read(leader, "partition", "default", "v2", rev2)
        check_read(leader, "partition", "serializable", "v2", rev2)
        check_read(isolated, "partition", "serializable", "v1", rev1)
        unavailable = read(isolated, "partition", "default")
        assert unavailable["rc"] != 0 and not unavailable["value"], unavailable
        assert any(reason in unavailable["error"].lower() for reason in
                   ("deadline exceeded", "request timed out", "no leader")), unavailable
        docker("network", "connect", "--alias", isolated, network, members[isolated])
        for n in NODES:
            check_read(n, "restored", "serializable", "v2", rev2, wait=True)
            check_read(n, "restored", "default", "v2", rev2)
        return dict(series=series, key=key, cluster_id=hex(statuses[leader]["header"]["cluster_id"]),
                    leader=leader, isolated=isolated, rev1=rev1, rev2=rev2,
                    etcd_version=statuses[leader]["version"],
                    etcdctl=ctl(leader, "version")["stdout"].strip())

    trials = []
    for series in (1, 2, 3):
        with ExitStack() as stack:
            trials.append(trial(series, stack))
    with (output / "reads.csv").open("w") as out:
        writer = csv.DictWriter(out, fieldnames=rows[0], lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)
    summary = dict(trials=trials, image=IMAGE, command_deadline=DEADLINE, seed=None, command=sys.argv,
                   git=subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=Path(__file__).parent,
                                               text=True).strip(),
                   python=sys.version, docker=docker("version", "--format", "{{.Server.Version}}")["stdout"].strip())
    (output / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("output", type=Path, help="new directory for raw commands and readings")
    run(parser.parse_args().output.resolve())
