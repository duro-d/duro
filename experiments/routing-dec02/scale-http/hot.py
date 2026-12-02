"""Measure new placements while actual spends run on one fixed quota owner."""

import argparse
import base64
import csv
import hashlib
import importlib.util
import itertools
import json
import platform
import random
import subprocess
import sys
import tempfile
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from pathlib import Path

sys.dont_write_bytecode = True
HERE = Path(__file__).resolve().parent
LIMIT = 100000
PERIOD = 0.005
GAUGES = (
    "worker_busy_ratio_min",
    "worker_busy_ratio_max",
    "worker_queue_min",
    "worker_queue_max",
    "hrw_fallbacks_total",
    "moves_total",
)


def module(name, path):
    spec = importlib.util.spec_from_file_location(name, path)
    result = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(result)
    return result


def require(condition, detail):
    if not condition:
        raise ValueError(detail)


def write_csv(path, rows):
    with path.open("w", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=rows[0], lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)


def run_trial(scale, e2e, directory, bins, seed, policy, count, packet):
    ids, _ = scale.generate(seed, count)
    anchor = f"hot-{seed}"
    clocks = []
    raw = []
    worker_polls = {}
    started = time.monotonic()

    def elapsed():
        return round(time.monotonic() - started, 6)

    with ExitStack() as stack:
        public, admin, private, token = scale.start(
            e2e, stack, directory, bins, ["w001", "w002"], policy
        )

        def metrics(label):
            body = e2e.request("http://" + private + "/metrics")[1]
            readings = {}
            for line in body.splitlines():
                for key in GAUGES:
                    if line.startswith("duro_routing_" + key + " "):
                        readings[key] = float(line.split()[1])
            clocks.append({"t": elapsed(), "phase": label, **readings})
            return readings

        def poll(label):
            result = json.loads(
                subprocess.check_output(
                    [bins / "hot-poll", directory / "membership.json", anchor],
                    text=True,
                )
            )
            worker_polls[label] = {"t": elapsed(), "workers": result}
            return result

        def api(op, body):
            return e2e.expect(
                e2e.request("http://" + public + "/v1/" + op, body, token)
            )

        def create(obj):
            require(
                api(
                    "create",
                    {
                        "request_id": "init",
                        "object_id": obj,
                        "type": "quota",
                        "version": "1",
                        "input": {"limit": LIMIT},
                    },
                )
                == {"object_id": obj, "result": None},
                obj,
            )

        def owner(obj):
            return e2e.expect(
                e2e.request("http://" + admin + "/owner?object_id=" + obj)
            )["worker_id"]

        e2e.eventually(lambda: "worker_busy_ratio_max" in metrics("warmup"))
        api("registerType", packet)
        create(anchor)
        hot_owner = owner(anchor)
        # Let the anchor's init leave the worker's one-second window.
        time.sleep(2.2)

        def get_idle():
            observed = metrics("waiting-for-idle")
            if observed.get("worker_busy_ratio_max") != 0:
                return None
            window = poll("idle")
            if all(v["busy"] == 0 and v["anchor_calls"] == 0 for v in window.values()):
                return observed
            return None

        idle = e2e.eventually(get_idle, timeout=10)
        stop = threading.Event()

        def pressure():
            serial = 0
            next_call = time.monotonic()
            while not stop.is_set():
                request = {
                    "object_id": anchor,
                    "method": "spend",
                    "request_id": f"spend-{serial}",
                    "argument": {"amount": 1},
                }
                observed = api("invoke", request)["result"]["remaining"]
                raw.append(
                    {
                        "serial": serial,
                        "t": elapsed(),
                        "expected_remaining": LIMIT - serial - 1,
                        "observed_remaining": observed,
                    }
                )
                require(observed == LIMIT - serial - 1, raw[-1])
                serial += 1
                # One sender, at most 200 requests/s; never send a catch-up burst.
                next_call = max(next_call + PERIOD, time.monotonic())
                stop.wait(max(0, next_call - time.monotonic()))

        with ThreadPoolExecutor(max_workers=1) as pool:
            future = pool.submit(pressure)
            try:
                deadline = time.monotonic() + 8
                while True:
                    if future.done():
                        future.result()
                    before = metrics("waiting-for-gap")
                    gap = before.get("worker_busy_ratio_max", 0) - before.get(
                        "worker_busy_ratio_min", 0
                    )
                    if (gap > 0 and len(raw) >= 50) or time.monotonic() >= deadline:
                        pre = poll("before")
                        active = pre[hot_owner]
                        other = next(s for w, s in pre.items() if w != hot_owner)
                        separated = (
                            gap > 0
                            and active["anchor_calls"] >= 2
                            and active["busy"] > other["busy"]
                        )
                        if separated or time.monotonic() >= deadline:
                            break
                    time.sleep(0.05)
                fallback_before = before["hrw_fallbacks_total"]
                begin = elapsed()
                for idx, obj in enumerate(ids):
                    create(obj)
                    if idx % 32 == 31:
                        metrics("creating")
                end = elapsed()
                after = metrics("after")
                poll("after")
            finally:
                stop.set()
            future.result()
        require(
            api("read", {"object_id": anchor})
            == {"kv": {"remaining": LIMIT - len(raw)}},
            anchor,
        )
        final_owner = owner(anchor)
        expected_owners = {}
        for obj in ids:
            require(
                api("read", {"object_id": obj}) == {"kv": {"remaining": LIMIT}}, obj
            )
            expected_owners[obj] = owner(obj)
    (directory / "controller.json").write_text(json.dumps(clocks, indent=2) + "\n")
    (directory / "worker-samples.json").write_text(
        json.dumps(worker_polls, indent=2) + "\n"
    )
    write_csv(directory / "spends.csv", raw)
    first = {}
    with (directory / "router.log").open() as stream:
        for line in stream:
            try:
                event = json.loads(line)
            except ValueError:
                continue
            if event.get("operation") == "create" and event.get("code") == "OK":
                first[event["object_id"]] = event["worker_id"]
    require(
        set(first) == {anchor, *ids} and first[anchor] == hot_owner,
        (seed, policy, "missing assignments"),
    )
    write_csv(
        directory / "assignments.csv",
        [
            {
                "object_index": idx,
                "object_id": obj,
                "first_worker": first[obj],
                "final_worker": expected_owners[obj],
            }
            for idx, obj in enumerate(ids)
        ],
    )
    cold_owner = next(k for k in pre if k != hot_owner)
    row = {
        "policy": policy,
        "seed": seed,
        "objects": count,
        "corpus_sha256": hashlib.sha256("\n".join(ids).encode()).hexdigest(),
        "anchor_initial": hot_owner,
        "anchor_final": final_owner,
        "idle_busy_max": idle["worker_busy_ratio_max"],
        "controller_pre_min": before["worker_busy_ratio_min"],
        "controller_pre_max": before["worker_busy_ratio_max"],
        "worker_hot_busy": pre[hot_owner]["busy"],
        "worker_other_busy": pre[cold_owner]["busy"],
        "worker_hot_anchor_calls": pre[hot_owner]["anchor_calls"],
        "worker_hot_queue": pre[hot_owner]["queue"],
        "worker_other_queue": pre[cold_owner]["queue"],
        "controller_gap_observed": gap > 0,
        "active_window_confirmed": separated,
        "new_on_anchor": sum(first[obj] == hot_owner for obj in ids),
        "new_on_other": sum(first[obj] != hot_owner for obj in ids),
        "spends_verified": len(raw),
        "spends_during_creates": sum(begin <= r["t"] <= end for r in raw),
        "create_ms": round(1000 * (end - begin), 3),
        "final_reads_verified": count + 1,
        "remaining": LIMIT - len(raw),
        "moves": int(after["moves_total"] - before["moves_total"]),
        "fallbacks_during_create": int(after["hrw_fallbacks_total"] - fallback_before),
        "owner_changes": sum(first[obj] != expected_owners[obj] for obj in ids),
    }
    return row


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("worktree", type=Path)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    repo = args.worktree.resolve()
    out = args.out.resolve()
    scale = module("http_scale", HERE / "run.py")
    rev = subprocess.check_output(
        ["git", "rev-parse", "HEAD"], cwd=repo, text=True
    ).strip()
    require(
        rev == scale.REV
        and not subprocess.check_output(
            ["git", "status", "--porcelain", "--", "api", "routing"], cwd=repo
        ),
        "expected clean source at " + scale.REV,
    )
    e2e = module("e2e", repo / "routing/e2e/run.py")
    out.mkdir(parents=True, exist_ok=False)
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
    cases = list(itertools.product(scale.DEFAULT_SEEDS, ["hrw", "load"]))
    random.Random(scale.ORDER_SEED).shuffle(cases)
    (out / "environment.json").write_text(
        json.dumps(
            {
                "revision": rev,
                "system": platform.platform(),
                "go": subprocess.check_output(["go", "version"], text=True).strip(),
                "python": platform.python_version(),
                "docker": subprocess.check_output(
                    ["docker", "version", "--format", "{{.Server.Version}}"], text=True
                ).strip(),
                "etcd": e2e.ETCD,
                "case_order": cases,
                "order_seed": scale.ORDER_SEED,
                "worker_count": 2,
                "objects": 192,
                "sender_interval_seconds": PERIOD,
                "gap_wait_limit_seconds": 8,
                "lease_seconds": 120,
            },
            indent=2,
        )
        + "\n"
    )
    rows = []
    with tempfile.TemporaryDirectory() as temp:
        bins = Path(temp)
        for name, path in [
            ("mock", "./cmd/mock"),
            ("router", "./cmd/router"),
            ("hot-poll", HERE / "hot-poll.go"),
        ]:
            subprocess.run(
                ["go", "build", "-o", bins / name, path],
                cwd=repo / "routing",
                check=True,
            )
        for seed, policy in cases:
            directory = out / f"{policy}-{seed}"
            directory.mkdir()
            result = run_trial(scale, e2e, directory, bins, seed, policy, 192, packet)
            rows.append(result)
            write_csv(out / "hot-cases.csv", rows)
            print(
                policy,
                seed,
                result["new_on_anchor"],
                "/ 192 on anchor",
                result["anchor_initial"],
                flush=True,
            )
    for seed in scale.DEFAULT_SEEDS:
        pair = [r for r in rows if r["seed"] == seed]
        require(
            len(pair) == 2
            and len({(r["corpus_sha256"], r["anchor_initial"]) for r in pair}) == 1,
            (seed, "unpaired"),
        )
    print("All 3 pairs verified.")


if __name__ == "__main__":
    main()
