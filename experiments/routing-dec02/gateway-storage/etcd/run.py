#!/usr/bin/env python3
import argparse
import base64
import json
import subprocess
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path


IMAGE = "quay.io/coreos/etcd:v3.6.5"
NODES = ["member1", "member2", "member3"]
KEY = "/lab/owner"


def main(output):
    output.mkdir(parents=True, exist_ok=False)
    tag = "duro-etcd-lab-" + uuid.uuid4().hex[:12]
    containers = {}
    network = None

    def docker(*args, label="", stdin=None, check=True):
        started = time.monotonic()
        utc = datetime.now(timezone.utc).isoformat()
        command = ["docker", *args]
        result = subprocess.run(command, input=stdin, text=True, capture_output=True, timeout=40)
        event = dict(utc=utc, label=label, argv=command, stdin=stdin, rc=result.returncode,
                     elapsed_s=round(time.monotonic() - started, 3),
                     stdout=result.stdout, stderr=result.stderr)
        with (output / "commands.jsonl").open("a") as log:
            log.write(json.dumps(event) + "\n")
        if check:
            result.check_returncode()
        return result

    def ctl(node, *args, endpoints="127.0.0.1:2379", **options):
        return docker("exec", "-i", containers[node], "etcdctl", "--endpoints=" + endpoints,
                      "--dial-timeout=1s", "--command-timeout=3s", *args, **options)

    def healthy(node, endpoints):
        for _ in range(12):
            probe = ctl(node, "endpoint", "health", endpoints=endpoints, check=False)
            if probe.returncode == 0:
                return
            time.sleep(0.25)
        raise RuntimeError("etcd health probe failed")

    def cas(node, old, new, label, check=True):
        txn = f'value("{KEY}") = "{old}"\n\nput {KEY} {new}\n\nget {KEY}\n\n'
        result = ctl(node, "txn", "-w", "json", label=label, stdin=txn, check=check)
        if check and not json.loads(result.stdout).get("succeeded"):
            raise RuntimeError(f"Compare failed: {label}")
        return result

    def read_owner(node, label):
        result = ctl(node, "get", KEY, "--consistency=l", "-w", "json", label=label)
        record, = json.loads(result.stdout)["kvs"]
        return base64.b64decode(record["value"]).decode(), record["mod_revision"]

    try:
        version = docker("version", "--format", "{{.Server.Version}}").stdout.strip()
        digest = docker("image", "inspect", IMAGE, "--format", "{{index .RepoDigests 0}}").stdout.strip()
        network = docker("network", "create", "--internal", tag).stdout.strip()
        cluster = ",".join(f"{n}=http://{n}:2380" for n in NODES)
        for n in NODES:
            containers[n] = docker(
                "run", "--pull=never", "-d", "--name", f"{tag}-{n}", "--network", network,
                "--network-alias", n, digest, "etcd", "--name", n, "--data-dir", "/tmp/lab-data",
                "--listen-client-urls", "http://0.0.0.0:2379", "--advertise-client-urls",
                f"http://{n}:2379", "--listen-peer-urls", "http://0.0.0.0:2380",
                "--initial-advertise-peer-urls", f"http://{n}:2380", "--initial-cluster", cluster,
                "--initial-cluster-token", tag, "--heartbeat-interval=100", "--election-timeout=1000"
            ).stdout.strip()
        endpoints = ",".join(n + ":2379" for n in NODES)
        healthy(NODES[0], endpoints)
        state = json.loads(ctl(NODES[0], "endpoint", "status", "-w", "json", endpoints=endpoints).stdout)
        ids = {s["Status"]["header"]["member_id"] for s in state}
        leaders = {s["Status"]["leader"] for s in state}
        if len(ids) != 3 or len(leaders) != 1 or not leaders.issubset(ids):
            raise RuntimeError("Members did not agree on the leader")
        leader = next(s["Endpoint"].split(":")[0] for s in state if s["Status"]["header"]["member_id"] in leaders)
        followers = [n for n in NODES if n != leader]
        ctl(leader, "version")
        ctl(leader, "put", KEY, "one", label="3/3 put")
        docker("kill", containers[followers[0]], label="kill first follower")
        cas(leader, "one", "two", "2/3 CAS")
        before, revision_before = read_owner(leader, "2/3 read")
        if before != "two":
            raise RuntimeError(f"Unexpected value after 2/3 CAS: {before}")
        docker("kill", containers[followers[1]], label="kill second follower")
        attempt = cas(leader, "two", "three", "1/3 CAS", check=False)
        if attempt.returncode == 0 or not any(msg in attempt.stderr.lower() for msg in
                                              ("deadline exceeded", "etcdserver: request timed out")):
            raise RuntimeError(f"Expected timeout on 1/3: {attempt.stderr}")
        docker("start", containers[followers[1]], label="recover second follower")
        healthy(leader, f"{leader}:2379,{followers[1]}:2379")
        after, revision_after = read_owner(leader, "2/3 reconcile after deadline")
        if not ((after, revision_after) == (before, revision_before) or
                (after == "three" and revision_after > revision_before)):
            raise RuntimeError(f"Unexpected reconciliation state: {after} at {revision_after}")
        cas(leader, after, "four", "2/3 CAS after reconciliation")
        final, revision_final = read_owner(followers[1], "2/3 read from restarted member")
        if final != "four" or revision_final <= revision_after:
            raise RuntimeError("Recovered cluster failed to acknowledge new value")
        summary = dict(image=digest, server=state[0]["Status"]["version"], docker=version,
                       leader_before_fault=leader, killed_in_order=followers,
                       cas_2_of_3=dict(value=before, mod_revision=revision_before),
                       cas_1_of_3=dict(rc=attempt.returncode, client_deadline_s=3,
                                        error=attempt.stderr.strip().splitlines()[-1]),
                       reconciled=dict(value=after, mod_revision=revision_after),
                       recovered_cas=dict(value=final, mod_revision=revision_final))
    finally:
        for container in containers.values():
            docker("rm", "-f", "-v", container, label="cleanup container")
        if network:
            docker("network", "rm", network, label="cleanup network")
    (output / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("output", type=Path, help="new directory for commands.jsonl and summary.json")
    main(parser.parse_args().output)
