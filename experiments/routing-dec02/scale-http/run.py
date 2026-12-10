"""Measure checked quota calls through a real HTTP router and distinct worker gRPC listeners."""

import argparse
import base64
import collections
import csv
import hashlib
import importlib.util
import itertools
import json
import os
import platform
import random
import secrets
import subprocess
import sys
import tempfile
import time
import traceback
from contextlib import ExitStack
from pathlib import Path

REV = "baa160191bc2dafde0b1d148db1c86a913eec05a"
START = 10000
ORDER_SEED = 20261202
DEFAULT_SEEDS = [104729, 130363, 155921]
sys.dont_write_bytecode = True


def generate(seed, count):
    rng = random.Random(seed)
    ids = [f"q-{rng.getrandbits(96):024x}" for _ in range(count)]
    if len(set(ids)) != count:
        raise ValueError("duplicate synthetic object ID")
    spread = list(range(count))
    rng.shuffle(spread)
    hot = spread[: max(1, count // 5)]
    cold = spread[len(hot) :]
    biased = [rng.choice(hot) for _ in range(count * 4 // 5)]
    biased += [rng.choice(cold) for _ in range(count - len(biased))]
    rng.shuffle(biased)
    return ids, [
        (phase, idx, rng.randint(1, 3))
        for phase, seq in [("uniform", spread), ("skew", biased)]
        for idx in seq
    ]


def snapshot(e2e, etcd):
    prefix = b"/duro/workers/"

    def encode(value):
        return base64.b64encode(value).decode()

    data = {"key": encode(prefix), "range_end": encode(prefix[:-1] + b"0")}
    result = e2e.expect(e2e.request("http://" + etcd + "/v3/kv/range", data))
    return {
        base64.b64decode(r["key"]).decode().split("/")[-1]: base64.b64decode(
            r["value"]
        ).decode()
        for r in result.get("kvs", [])
    }


def start(e2e, stack, directory, binaries, workers, policy):
    etcd, state, admin, public, private = e2e.ports(5)
    instance = subprocess.check_output(
        [
            "docker",
            "run",
            "--detach",
            "--rm",
            "-p",
            etcd + ":2379",
            e2e.ETCD,
            "/usr/local/bin/etcd",
            "--name=default",
            "--data-dir=/tmp/duro-scale",
            "--listen-client-urls=http://0.0.0.0:2379",
            "--advertise-client-urls=http://127.0.0.1:2379",
        ],
        text=True,
    ).strip()
    stack.callback(
        subprocess.run,
        ["docker", "stop", "-t", "3", instance],
        stdout=subprocess.DEVNULL,
        check=True,
    )
    env = dict(
        os.environ,
        DURO_TOKEN=secrets.token_urlsafe(),
        DURO_CONTROLLER_TOKEN=secrets.token_urlsafe(),
    )

    def launch(name, args):
        log = stack.enter_context((directory / f"{name}.log").open("w"))
        proc = subprocess.Popen(
            [binaries / name, *args], env=env, stdout=log, stderr=subprocess.STDOUT
        )
        stack.callback(e2e.stop, proc)

    e2e.eventually(lambda: e2e.request("http://" + etcd + "/health")[0] == 200)
    # The kernel chooses a different loopback port per worker listener.
    spec = ",".join(f"{wid}=127.0.0.1:0" for wid in workers)
    launch(
        "mock",
        [
            "-state-listen",
            state,
            "-admin-listen",
            admin,
            "-workers",
            spec,
            "-etcd",
            etcd,
            "-lease",
            "120s",
        ],
    )

    def complete_membership():
        registered = snapshot(e2e, etcd)
        if set(registered) == set(workers) and len(set(registered.values())) == len(
            workers
        ):
            return registered

    registry = e2e.eventually(complete_membership, timeout=40)
    (directory / "membership.json").write_text(
        json.dumps(registry, sort_keys=True) + "\n"
    )
    launch(
        "router",
        [
            "-listen",
            public,
            "-private-listen",
            private,
            "-policy",
            policy,
            "-etcd",
            etcd,
            "-state",
            state,
        ],
    )
    e2e.eventually(lambda: e2e.request("http://" + public + "/readyz")[0] == 204)
    metric = f'duro_routing_is_controller{{policy="{policy}"}} 1'
    e2e.eventually(
        lambda: metric in e2e.request("http://" + private + "/metrics")[1].splitlines()
    )
    return public, admin, private, env["DURO_TOKEN"]


def trial(e2e, directory, binaries, size, policy, seed, count, packet, start_mode):
    workers = [f"w{i:03}" for i in range(1, size + 1)]
    ids, spends = generate(seed, count)
    expected = [START] * count
    valid = collections.Counter()
    errors = 0
    placements = collections.Counter()
    final = collections.Counter()
    final_sum = 0
    workload_digest = hashlib.sha256(
        json.dumps([ids, spends], separators=(",", ":")).encode()
    ).hexdigest()
    with ExitStack() as stack:
        public, admin, private, token = start(
            e2e, stack, directory, binaries, workers, policy
        )
        if start_mode == "sampled":

            def have_worker_samples():
                metrics = e2e.request("http://" + private + "/metrics")[1]
                return any(
                    line.startswith("duro_routing_worker_busy_ratio_max ")
                    for line in metrics.splitlines()
                )

            e2e.eventually(have_worker_samples)
        (directory / "initial-metrics.txt").write_text(
            e2e.request("http://" + private + "/metrics")[1]
        )
        e2e.expect(e2e.request("http://" + public + "/v1/registerType", packet, token))
        output = stack.enter_context(
            (directory / "operations.csv").open("w", newline="")
        )
        writer = csv.writer(output)
        writer.writerow(
            [
                "operation",
                "phase",
                "object_index",
                "amount",
                "expected_remaining",
                "observed_remaining",
                "status",
                "code",
                "checked_ok",
                "elapsed_us",
            ]
        )

        def call(op, phase, idx, payload, expected_response):
            nonlocal errors
            begin = time.monotonic_ns()
            try:
                status, raw = e2e.request(
                    "http://" + public + "/v1/" + op, payload, token
                )
                body = json.loads(raw)
                ok = status == 200 and body == expected_response
                code = body.get("code", "OK" if ok else "UNEXPECTED_RESPONSE")
            except (OSError, ValueError) as err:
                status, body, ok, code = 0, {}, False, type(err).__name__
            if op == "create":
                expected_value = observed_value = None
                amount = None
            else:
                key = "result" if op == "invoke" else "kv"
                expected_value = expected_response[key]["remaining"]
                observed = body.get(key)
                observed_value = (
                    observed.get("remaining") if isinstance(observed, dict) else None
                )
                amount = payload.get("argument", {}).get("amount")
            writer.writerow(
                [
                    op,
                    phase,
                    idx,
                    amount,
                    expected_value,
                    observed_value,
                    status,
                    code,
                    int(ok),
                    (time.monotonic_ns() - begin) // 1000,
                ]
            )
            errors += int(not ok)
            valid[phase] += int(ok)
            return body

        for idx, obj in enumerate(ids):
            call(
                "create",
                "create",
                idx,
                {
                    "object_id": obj,
                    "type": "quota",
                    "version": "1",
                    "input": {"limit": START},
                    "request_id": "init",
                },
                {"object_id": obj, "result": None},
            )
        for serial, (phase, idx, amount) in enumerate(spends):
            expected[idx] -= amount
            call(
                "invoke",
                phase,
                idx,
                {
                    "object_id": ids[idx],
                    "method": "spend",
                    "argument": {"amount": amount},
                    "request_id": f"s{serial}",
                },
                {"result": {"remaining": expected[idx]}},
            )
        for idx, obj in enumerate(ids):
            body = call(
                "read",
                "read",
                idx,
                {"object_id": obj},
                {"kv": {"remaining": expected[idx]}},
            )
            value = body.get("kv", {}).get("remaining")
            if type(value) is int:
                final_sum += value
            status, data = e2e.request("http://" + admin + "/owner?object_id=" + obj)
            owner = json.loads(data)
            if (
                status != 200
                or owner.get("worker_id") not in workers
                or owner.get("epoch", 0) < 1
            ):
                errors += 1
            else:
                final[owner["worker_id"]] += 1
        (directory / "metrics.txt").write_text(
            e2e.request("http://" + private + "/metrics")[1]
        )

    # The public API returns no node address. The gateway logs record the observed assignment for each create.
    created = set()
    for line in (directory / "router.log").read_text().splitlines():
        try:
            event = json.loads(line)
        except ValueError:
            continue
        if event.get("operation") == "create" and event.get("code") == "OK":
            obj, wid = event["object_id"], event["worker_id"]
            if obj not in created and wid in workers:
                placements[wid] += 1
                created.add(obj)
    errors += int(created != set(ids))
    with (directory / "owners.csv").open("w", newline="") as file:
        writer = csv.writer(file)
        writer.writerow(["worker_id", "initial_objects", "final_objects"])
        writer.writerows((wid, placements[wid], final[wid]) for wid in workers)
    return {
        "workers": size,
        "policy": policy,
        "seed": seed,
        "objects": count,
        "registered_endpoints": len(workers),
        "workload_sha256": workload_digest,
        "unique_initial": len(placements),
        "unique_final": len(final),
        "initial_min": min(placements[w] for w in workers),
        "initial_max": max(placements.values(), default=0),
        "create_ok": valid["create"],
        "uniform_spend_ok": valid["uniform"],
        "skew_spend_ok": valid["skew"],
        "read_ok": valid["read"],
        "verified_owners": sum(final.values()),
        "errors": errors,
        "expected_final_sum": sum(expected),
        "actual_final_sum": final_sum,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("worktree", type=Path)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--start", choices=["cold", "sampled"], default="cold")
    parser.add_argument("--sizes", type=int, nargs="+", default=[1, 4, 16, 64, 100])
    parser.add_argument(
        "--policies", choices=["hrw", "load"], nargs="+", default=["hrw", "load"]
    )
    parser.add_argument("--seeds", type=int, nargs="+", default=DEFAULT_SEEDS)
    parser.add_argument("--objects", type=int, default=192)
    args = parser.parse_args()
    if args.objects < 5 or any(n < 1 for n in args.sizes):
        parser.error("requires at least 5 objects and a non-empty pool")
    repo = args.worktree.resolve()
    out = args.out.resolve()
    rev = subprocess.check_output(
        ["git", "rev-parse", "HEAD"], cwd=repo, text=True
    ).strip()
    if rev != REV or subprocess.check_output(
        ["git", "status", "--porcelain", "--", "api", "routing"], cwd=repo
    ):
        raise SystemExit(f"expected clean api and routing at {REV}")
    out.mkdir(parents=True, exist_ok=False)
    spec = importlib.util.spec_from_file_location("e2e", repo / "routing/e2e/run.py")
    e2e = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(e2e)
    cases = list(itertools.product(args.sizes, args.policies, args.seeds))
    random.Random(ORDER_SEED).shuffle(cases)
    bundle = (repo / "routing/e2e/fixtures/quota.js").read_bytes()
    packet = {
        "manifest": {
            "type": "quota",
            "version": "1",
            "runtime": "javascript-v8",
            "format": "esm",
            "methods": ["spend", "getRemaining"],
            "sha256": hashlib.sha256(bundle).hexdigest(),
        },
        "bundle": base64.b64encode(bundle).decode(),
    }
    (out / "environment.json").write_text(
        json.dumps(
            {
                "git": rev,
                "go": subprocess.check_output(["go", "version"], text=True).strip(),
                "python": platform.python_version(),
                "host": platform.platform(),
                "cpu_count": os.cpu_count(),
                "etcd": e2e.ETCD,
                "docker": subprocess.check_output(
                    ["docker", "version", "--format", "{{.Server.Version}}"], text=True
                ).strip(),
                "workers_lease_s": 120,
                "start_mode": args.start,
                "order_seed": ORDER_SEED,
                "cases": cases,
                "objects_per_seed": args.objects,
                "quota_bundle_sha256": packet["manifest"]["sha256"],
            },
            indent=2,
        )
        + "\n"
    )
    failed = []
    with (
        tempfile.TemporaryDirectory() as tmp,
        (out / "summary.csv").open("w", newline="") as summary,
    ):
        binaries = Path(tmp)
        writer = None
        for cmd in ["router", "mock"]:
            subprocess.run(
                ["go", "build", "-o", binaries / cmd, "./cmd/" + cmd],
                cwd=repo / "routing",
                check=True,
            )
        for size, policy, seed in cases:
            name = f"{policy}-n{size}-s{seed}"
            directory = out / name
            directory.mkdir()
            try:
                result = trial(
                    e2e,
                    directory,
                    binaries,
                    size,
                    policy,
                    seed,
                    args.objects,
                    packet,
                    args.start,
                )
                if writer is None:
                    writer = csv.DictWriter(summary, fieldnames=list(result))
                    writer.writeheader()
                writer.writerow(result)
                summary.flush()
                if result["errors"]:
                    raise AssertionError(f"{result['errors']} mismatches")
                print(
                    name, "OK", result["unique_initial"], "selected workers", flush=True
                )
            except Exception:  # noqa: BLE001 - record each failed trial before the batch continues
                detail = traceback.format_exc()
                (directory / "failure.txt").write_text(detail)
                failed.append(name)
                print(name, "FAILED", detail, flush=True)
    (out / "failed.json").write_text(json.dumps(failed) + "\n")
    raise SystemExit(bool(failed))


if __name__ == "__main__":
    main()
