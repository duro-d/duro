#!/usr/bin/env python3
"""Measure HTTP clients against one HRW router and a private two-worker fixture."""

import argparse
import base64
from collections import Counter
from contextlib import ExitStack, contextmanager
import gzip
import hashlib
import json
import os
from pathlib import Path
import platform
import re
import resource
import secrets
import signal
import struct
import subprocess
import sys
import threading
import time
import uuid
from urllib.parse import urlencode

ROUTING = Path(__file__).resolve().parents[2] / "routing"
sys.dont_write_bytecode = True
sys.path.insert(0, str(ROUTING / "e2e"))
import run as e2e

QUOTA = 1_000_000_000
WORKERS = ("a", "b")


def save(path, data):
    path.write_text(json.dumps(data, indent=2, sort_keys=True) + "\n")


def output(*args):
    return subprocess.check_output(args, text=True).strip()


def checksum(path):
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def stderr_tail(stream, path):
    tail = bytearray()
    with stream:
        for chunk in iter(lambda: stream.read(8192), b""):
            tail.extend(chunk)
            del tail[:-16_384]
    path.write_bytes(tail)


def config(args):
    drivers = [Path(__file__), Path(e2e.__file__)]
    if args.services is not None:
        drivers.append(Path(__file__).with_name("services.py"))
    return {
        **{k: v for k, v in vars(args).items() if k not in ("bin", "out")},
        "services": args.services or 1, "service_group": args.services is not None,
        "go": output("go", "version"),
        "git": output("git", "-C", str(ROUTING), "rev-parse", "HEAD"),
        "binary_sha256": {name: checksum(args.bin / name) for name in ("mock", "router", "loadgen")},
        "driver_sha256": {path.name: checksum(path) for path in drivers},
        "docker": output("docker", "version", "--format", "{{.Server.Version}}"),
        "etcd_image": e2e.ETCD, "python": platform.python_version(),
        "platform": platform.platform(), "logical_cpus": os.cpu_count(),
        "gomaxprocs_env": os.environ.get("GOMAXPROCS"),
        "nofile_soft_hard": list(resource.getrlimit(resource.RLIMIT_NOFILE)),
        "policy": "hrw", "starting_quota": QUOTA, "mock_lease": "9s",
        "workers": WORKERS, "started_unix_s": time.time(),
    }


@contextmanager
def stand(binary, dest):
    etcd, state, a, b, admin, public, private = e2e.ports(7)
    token = secrets.token_urlsafe()
    env = dict(os.environ, DURO_TOKEN=token, DURO_CONTROLLER_TOKEN=secrets.token_urlsafe())
    with ExitStack() as stack:
        container = "duro-scale-" + uuid.uuid4().hex
        stack.callback(subprocess.run, ["docker", "rm", "-f", container],
                       stdout=subprocess.DEVNULL, check=False)
        subprocess.run(["docker", "run", "--detach", "--name", container, "-p", etcd + ":2379",
                        e2e.ETCD, "/usr/local/bin/etcd", "--name=default", "--data-dir=/tmp/duro-etcd",
                        "--listen-client-urls=http://0.0.0.0:2379",
                        "--advertise-client-urls=http://127.0.0.1:2379"],
                       check=True, stdout=subprocess.DEVNULL)
        etcd_url = "http://" + etcd
        e2e.eventually(lambda: e2e.request(etcd_url + "/health")[0] == 200)

        processes = {}

        def launch(name, *flags):
            # router logs every request to stdout, including near the overload threshold.
            proc = subprocess.Popen([binary / name, *flags], env=env,
                                    stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)
            processes[name] = proc
            reader = threading.Thread(target=stderr_tail, args=(proc.stderr, dest / (name + ".stderr")))
            reader.start()
            stack.callback(reader.join)
            stack.callback(e2e.stop, proc)

        launch("mock", "-state-listen", state, "-workers", f"a={a},b={b}",
               "-admin-listen", admin, "-etcd", etcd, "-lease", "9s")
        # Let the router's first discovery snapshot see both worker registrations.
        for worker in WORKERS:
            key = base64.b64encode(("/duro/workers/" + worker).encode()).decode()
            e2e.eventually(lambda: e2e.expect(e2e.request(etcd_url + "/v3/kv/range", {"key": key})).get("kvs"))
        launch("router", "-listen", public, "-private-listen", private,
               "-etcd", etcd, "-state", state, "-policy", "hrw")
        url, metrics_url = "http://" + public, "http://" + private + "/metrics"
        e2e.eventually(lambda: e2e.request(url + "/readyz")[0] == 204)
        leader = 'duro_routing_is_controller{policy="hrw"} 1'
        e2e.eventually(lambda: leader in e2e.request(metrics_url)[1].splitlines())
        yield url, metrics_url, "http://" + admin, token, processes


def quota_objects(url, token, objects):
    def api(operation, payload):
        return e2e.expect(e2e.request(url + "/v1/" + operation, payload, token))

    bundle = (ROUTING / "e2e/fixtures/quota.js").read_bytes()
    manifest = dict(type="quota", version="1", format="esm", runtime="javascript-v8",
                    methods=["spend", "getRemaining"], sha256=hashlib.sha256(bundle).hexdigest())
    api("registerType", dict(manifest=manifest, bundle=base64.b64encode(bundle).decode()))
    for obj in objects:
        api("create", dict(object_id=obj, request_id="create-" + obj, type="quota",
                           version="1", input={"limit": QUOTA}))
        response = api("invoke", dict(object_id=obj, request_id="route-" + obj,
                                      method="getRemaining", argument=None))
        if response["result"]["remaining"] != QUOTA:
            raise RuntimeError(f"unexpected initial balance of {obj}: {response}")
    return api


def hrw_owner(obj):
    def weight(worker):
        key = b"".join(struct.pack(">I", len(field)) + field for field in (obj.encode(), worker.encode()))
        return hashlib.sha256(key).digest()
    return max(WORKERS, key=weight)


def cpu_seconds(value):
    days, sep, clock = value.partition("-")
    seconds = float(days) * 86400 if sep else 0
    parts = (clock if sep else value).split(":")
    return seconds + sum(float(part) * 60 ** pos for pos, part in enumerate(reversed(parts)))


def resources(processes, children, launcher_pid):
    names = {p.pid: (name, None) for name, p in processes.items() if p.poll() is None}
    names.update({pid: (name, launcher_pid) for name, pid in children.items()})
    result = {}
    if names:
        rows = output("ps", "-p", ",".join(map(str, names)), "-o", "pid=", "-o", "ppid=",
                      "-o", "stat=", "-o", "time=", "-o", "rss=")
        for row in rows.splitlines():
            pid, ppid, status, cpu, rss = row.split()
            name, expected_parent = names[int(pid)]
            if status.startswith("Z") or (expected_parent is not None and int(ppid) != expected_parent):
                continue
            result[name] = dict(cpu_s=cpu_seconds(cpu), rss_kib=int(rss))
    return result


def responses(body):
    counts = {}
    for line in body.splitlines():
        if line.startswith("duro_routing_request_seconds_count{"):
            labels = dict(re.findall(r'(\w+)="([^"]*)"', line))
            if labels["operation"] == "invoke":
                counts[labels["code"]] = int(float(line.rsplit(" ", 1)[1]))
    return counts


def audit(start, end, summary, before, after):
    balances, owners = start
    final, final_owners = end
    counts = summary["object_ok"]
    if set(counts) - set(balances) or sum(counts.values()) != summary["ok"]:
        raise ValueError("loadgen object counts disagree with its total or object set")
    mismatches = {}
    per_worker = Counter({worker: 0 for worker in WORKERS})
    for obj, initial in balances.items():
        ok = counts.get(obj, 0)
        per_worker[owners[obj]["worker_id"]] += ok
        if initial - final[obj] != ok:
            mismatches[obj] = dict(before=initial, after=final[obj], applied=initial - final[obj],
                                   acknowledged=ok, extra_applied=initial - final[obj] - ok)
    b, a = responses(before), responses(after)
    return dict(before_remaining=balances, after_remaining=final, object_ok=counts,
                applied=sum(balances.values()) - sum(final.values()), acknowledged=summary["ok"],
                owners_before=owners, owners_after=final_owners, stable_placement=owners == final_owners,
                worker_acknowledged=per_worker, mismatches=mismatches,
                client_error_kinds=summary["error_kinds"], generator_dropped=summary["dropped"],
                invoke_responses={k: a.get(k, 0) - b.get(k, 0) for k in sorted(a.keys() | b.keys())})


def audit_status(stage, result, summary):
    if not result["stable_placement"]:
        return "failed"
    mismatches = result["mismatches"]
    if not mismatches:
        return "matched"
    if stage != "warmup" or any(obj["extra_applied"] <= 0 for obj in mismatches.values()):
        return "failed"

    gateway = result["invoke_responses"]
    failures = result["client_error_kinds"] or {}
    extra = result["applied"] - result["acknowledged"]
    missing_ok = gateway.get("OK", 0) - result["acknowledged"]
    gateway_budget = missing_ok + gateway.get("UNAVAILABLE", 0)
    client_budget = summary["sent"] - result["acknowledged"]
    result["warmup_uncertainty"] = dict(extra_applied=extra, client_unacknowledged=client_budget,
                                        gateway_ok_unconfirmed=missing_ok, gateway_budget=gateway_budget)
    if set(gateway) - {"OK", "UNAVAILABLE", "OVERLOADED"} or any(n < 0 for n in gateway.values()):
        return "failed"
    if set(failures) - {"http_503", "transport", "timeout", "response_read"}:
        return "failed"
    if (sum(failures.values()) != client_budget or sum(gateway.values()) > summary["sent"]
            or failures.get("http_503", 0) > gateway.get("UNAVAILABLE", 0) + gateway.get("OVERLOADED", 0)
            or not 0 <= missing_ok <= client_budget - failures.get("http_503", 0)):
        return "failed"
    if 0 < extra <= min(client_budget, gateway_budget):
        return "unresolved_warmup"
    return "failed"


def spend_receipts(admin, obj, prefix):
    query = urlencode(dict(object_id=obj, request_prefix=prefix))
    return e2e.expect(e2e.request(admin + "/spend-receipts?" + query))


def reconcile_requests(dest, admin, prefix, summary, audit):
    files = sorted((dest / "services").glob("s*/attempts.jsonl")) if (dest / "services").is_dir() else [
        dest / "attempts.jsonl"]
    unjoined = {}
    with (dest / "receipts.jsonl").open("x") as journal:
        for obj in audit["before_remaining"]:
            receipts = spend_receipts(admin, obj, prefix + "-")
            for rid, receipt in receipts.items():
                unjoined[obj, rid] = receipt
                print(json.dumps(dict(object_id=obj, request_id=rid, result=receipt)), file=journal)

    seen = set()
    acknowledged = Counter()
    saved = Counter()
    outcomes = Counter()
    errors = Counter()
    with (dest / "request-exceptions.jsonl").open("x") as journal:
        for file in files:
            with file.open() as stream:
                for line in stream:
                    row = json.loads(line)
                    obj, rid = row["object_id"], row["request_id"]
                    key = (obj, rid)
                    if key in seen or obj not in audit["before_remaining"] or not rid.startswith(prefix + "-"):
                        raise ValueError(f"duplicate or out-of-stage attempt: {key}")
                    seen.add(key)
                    confirmed = row["http_status"] == 200 and not row.get("error")
                    if confirmed:
                        acknowledged[obj] += 1
                    if key not in unjoined:
                        outcomes["client_ok_without_receipt" if confirmed else "failed_without_receipt"] += 1
                        if confirmed:
                            errors["client_ok_without_receipt"] += 1
                            print(json.dumps(dict(row, result=None)), file=journal)
                        continue
                    receipt = unjoined.pop(key)
                    saved[obj] += 1
                    if not confirmed:
                        outcomes["failed_with_receipt"] += 1
                        print(json.dumps(dict(row, result=receipt)), file=journal)
                    elif isinstance(receipt, dict) and receipt.get("remaining") == row["remaining"]:
                        outcomes["client_ok_with_receipt"] += 1
                    else:
                        errors["client_result_differs_from_receipt"] += 1
                        print(json.dumps(dict(row, result=receipt)), file=journal)
        for (obj, rid), receipt in unjoined.items():
            saved[obj] += 1
            errors["receipt_without_attempt"] += 1
            print(json.dumps(dict(object_id=obj, request_id=rid, result=receipt)), file=journal)

    if len(seen) != summary["sent"] or acknowledged != Counter(audit["object_ok"]):
        errors["attempt_totals_differ_from_client_summary"] += 1
    for obj, before in audit["before_remaining"].items():
        if saved[obj] != before - audit["after_remaining"][obj]:
            errors["receipt_count_differs_from_object_debits"] += 1
    save(dest / "request-reconciliation.json", dict(
        attempted=len(seen), acknowledged_by_object=acknowledged, saved_by_object=saved,
        outcomes=outcomes, errors=errors))
    if errors:
        raise ValueError(f"incomplete request reconciliation; see {dest / 'request-reconciliation.json'}")


def run_stage(args, dest, prefix, duration, fixture, snapshot):
    url, metrics_url, admin, token, processes = fixture
    before_state = snapshot()
    generator = args.bin / "loadgen"
    command = [generator]
    if args.services is not None:
        command = [sys.executable, Path(__file__).with_name("services.py"),
                   "--bin", generator, "--services", str(args.services), "--"]
    command += ["-url", url, "-profile", args.profile, "-objects", str(args.objects),
                "-mode", args.mode, "-clients", str(args.clients), "-period", args.period,
                "-duration", duration, "-cap", str(args.cap), "-max-lag", args.max_lag,
                "-seed", str(args.seed), "-prefix", prefix, "-out", dest]
    if args.trace_requests and prefix == "measure":
        command.append("-trace-requests")
    start = time.monotonic()
    with gzip.open(dest / "samples.jsonl.gz", "wt", compresslevel=1) as journal:
        def sample(stage, measured=None):
            elapsed = time.monotonic() - start
            status, body = e2e.request(metrics_url)
            if status != 200:
                raise RuntimeError(f"router metrics returned HTTP {status}")
            procs = dict(processes)
            children = {}
            if measured is not None and args.services is None:
                procs["loadgen"] = measured
            if measured is not None and args.services is not None:
                procs["launcher"] = measured
                pids = dest / "services" / "pids.json"
                if pids.exists():
                    children = json.loads(pids.read_text())
            usage = resources(procs, children, measured.pid if measured else None)
            row = dict(stage=stage, elapsed_s=elapsed, processes=usage, metrics=body)
            if args.services is not None:
                live = {name: usage.pop(name) for name in children if name in usage}
                row["service_processes"] = live
                # Include the sum only when every service is alive throughout this sample.
                if len(live) == args.services:
                    usage["loadgen"] = {k: sum(p[k] for p in live.values()) for k in ("cpu_s", "rss_kib")}
                    usage["loadgen"]["live"] = len(live)
            journal.write(json.dumps(row, separators=(",", ":")) + "\n")
            return body

        before = sample("before")
        (dest / "metrics-before.prom").write_text(before)
        measured = subprocess.Popen(command, env=dict(os.environ, DURO_TOKEN=token))
        try:
            next_sample = time.monotonic() + 1
            while measured.poll() is None:
                try:
                    measured.wait(timeout=max(0, next_sample - time.monotonic()))
                except subprocess.TimeoutExpired:
                    sample("during", measured)
                    next_sample += 1
                    if next_sample < time.monotonic():
                        next_sample = time.monotonic() + 1
            if measured.returncode:
                raise subprocess.CalledProcessError(measured.returncode, command)
        finally:
            e2e.stop(measured)
        after = sample("after")
        (dest / "metrics-after.prom").write_text(after)
    summary = json.loads((dest / "summary.json").read_text())
    result = audit(before_state, snapshot(), summary, before, after)
    result["audit_status"] = audit_status(prefix, result, summary)
    save(dest / "audit.json", result)
    if args.trace_requests and prefix == "measure":
        reconcile_requests(dest, admin, prefix, summary, result)
    if result["audit_status"] == "failed":
        raise RuntimeError(f"placement or balance changed unexpectedly; see {dest / 'audit.json'}")
    if result["audit_status"] == "unresolved_warmup":
        print(f"Unresolved warmup debits: {result['warmup_uncertainty']['extra_applied']}; see {dest / 'audit.json'}",
              file=sys.stderr, flush=True)


def run(args):
    args.out.mkdir(parents=True, exist_ok=False)
    save(args.out / "config.json", config(args))
    objects = [f"q{i}" for i in range(args.objects)]
    with stand(args.bin, args.out) as fixture:
        url, _, admin, token, _ = fixture
        api = quota_objects(url, token, objects)

        def snapshot():
            balances = {obj: api("read", {"object_id": obj})["kv"]["remaining"] for obj in objects}
            owners = {obj: e2e.expect(e2e.request(admin + "/owner?object_id=" + obj)) for obj in objects}
            return balances, owners

        balances, owners = snapshot()
        for obj in objects:
            if balances[obj] != QUOTA or owners[obj] != {"worker_id": hrw_owner(obj), "epoch": 1}:
                raise RuntimeError(f"{obj}: unexpected initial balance or HRW placement: {balances[obj]}, {owners[obj]}")
        if args.warmup not in ("0", "0s"):
            dest = args.out / "warmup"
            dest.mkdir()
            run_stage(args, dest, "warmup", args.warmup, fixture, snapshot)
        run_stage(args, args.out, "measure", args.duration, fixture, snapshot)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bin", required=True, type=Path)
    parser.add_argument("--out", required=True, type=Path)
    parser.add_argument("--mode", required=True, choices=("closed", "open"))
    parser.add_argument("--profile", required=True, choices=("hot", "spread"))
    parser.add_argument("--clients", required=True, type=int)
    parser.add_argument("--objects", type=int, default=32)
    parser.add_argument("--seed", type=int, required=True)
    parser.add_argument("--cap", type=int, default=1024)
    parser.add_argument("--period", default="10s")
    parser.add_argument("--duration", default="10s")
    parser.add_argument("--warmup", default="0s")
    parser.add_argument("--max-lag", default="2ms", help="drop an open-loop slot after this dispatch delay")
    parser.add_argument("--services", type=int, help="synchronize this many independent client processes")
    parser.add_argument("--trace-requests", action="store_true", help="reconcile measured attempts with fixture receipts")
    args = parser.parse_args()
    if min(args.clients, args.objects, args.cap) < 1:
        parser.error("--clients, --objects and --cap must be positive")
    if args.services is not None and not 1 <= args.services <= min(args.clients, args.cap):
        parser.error("--services must be between 1 and the smaller of --clients and --cap")

    def terminate(signum, frame):
        raise SystemExit(128 + signum)

    signal.signal(signal.SIGTERM, terminate)
    run(args)


if __name__ == "__main__":
    main()
