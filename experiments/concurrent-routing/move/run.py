"""Measure /admin/move during regular HTTP traffic on the repository's e2e fixtures."""
import argparse
import base64
import csv
import hashlib
import json
import os
import platform
import random
import secrets
import subprocess
import sys
import tempfile
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from pathlib import Path

HERE = Path(__file__).resolve().parent
ROUTING = HERE.parents[2] / "routing"
sys.dont_write_bytecode = True
sys.path.insert(0, str(ROUTING / "e2e"))
import run as e2e

SEEDS = (731, 1301, 2027)
LANES, STEPS, LIMIT = 8, 48, 1000
OBJECTS = ("subject", "neighbor")
NOW = time.monotonic_ns


def save(path, value):
    path.write_text(json.dumps(value, indent=2) + "\n")


def write_csv(path, records):
    with path.open("w", newline="") as out:
        writer = csv.DictWriter(out, fieldnames=records[0], lineterminator="\n")
        writer.writeheader()
        writer.writerows(records)


def output(*cmd):
    return subprocess.check_output(cmd, text=True).strip()


def start(stack, binary, dest):
    etcd, state, admin, a, b, pub0, pub1, priv0, priv1 = e2e.ports(9)
    container = output(
        "docker", "run", "--rm", "-d", "-p", etcd + ":2379", e2e.ETCD,
        "/usr/local/bin/etcd", "--name=default", "--data-dir=/tmp/duro-move",
        "--listen-client-urls=http://0.0.0.0:2379", "--advertise-client-urls=http://127.0.0.1:2379",
    )
    stack.callback(subprocess.run, ["docker", "stop", "-t", "3", container],
                   stdout=subprocess.DEVNULL, check=True)
    e2e.eventually(lambda: e2e.request("http://" + etcd + "/health")[0] == 200)
    env = dict(os.environ, DURO_TOKEN=secrets.token_urlsafe(),
               DURO_CONTROLLER_TOKEN=secrets.token_urlsafe())

    def launch(name, program, *args):
        log = stack.enter_context((dest / (name + ".log")).open("w"))
        proc = subprocess.Popen([binary / program, *args], env=env, stdout=log, stderr=subprocess.STDOUT)
        stack.callback(e2e.stop, proc)

    launch("mock", "mock", "-state-listen", state, "-workers", f"a={a},b={b}",
           "-admin-listen", admin, "-etcd", etcd, "-lease", "9s")
    public = ["http://" + addr for addr in (pub0, pub1)]
    private = ["http://" + addr for addr in (priv0, priv1)]
    for i, (pub, priv) in enumerate(zip((pub0, pub1), (priv0, priv1))):
        launch(f"router{i}", "router", "-listen", pub, "-private-listen", priv,
               "-policy", "hrw", "-state", state, "-etcd", etcd)
    for url in public:
        e2e.eventually(lambda: e2e.request(url + "/readyz")[0] == 204)

    def elected():
        for i, url in enumerate(private):
            if 'duro_routing_is_controller{policy="hrw"} 1' in e2e.request(url + "/metrics")[1].splitlines():
                return (i,)

    leader, = e2e.eventually(elected)
    time.sleep(2)  # allow the initial membership scan and the 1 s transfer admission interval
    return public, private, "http://" + admin, leader, env["DURO_TOKEN"], env["DURO_CONTROLLER_TOKEN"]


def metrics(dest, private, stage):
    for i, url in enumerate(private):
        status, body = e2e.request(url + "/metrics")
        if status != 200:
            raise RuntimeError(f"metrics {stage} router {i}: {status}")
        (dest / f"metrics-{stage}-{i}.txt").write_text(body)


def scenario(dest, binary, seed, mode):
    with ExitStack() as stack:
        public, private, admin, leader, token, admin_token = start(stack, binary, dest)

        def api(i, path, body):
            return e2e.request(public[i] + "/v1/" + path, body, token)

        def owners():
            return {obj: e2e.expect(e2e.request(admin + "/owner?object_id=" + obj)) for obj in OBJECTS}

        def read():
            return {obj: [e2e.expect(api(i, "read", {"object_id": obj}))["kv"]["remaining"]
                          for i in range(2)] for obj in OBJECTS}

        pkg = (ROUTING / "e2e/fixtures/quota.js").read_bytes()
        manifest = dict(type="quota", version="1", format="esm", runtime="javascript-v8",
                        methods=["getRemaining", "spend"], sha256=hashlib.sha256(pkg).hexdigest())
        e2e.expect(api(0, "registerType", dict(manifest=manifest, bundle=base64.b64encode(pkg).decode())))
        for obj in OBJECTS:
            e2e.expect(api(0, "create", dict(object_id=obj, request_id="new-" + obj, type="quota",
                                             version="1", input=dict(limit=LIMIT))))
            for i in range(2):
                result = e2e.expect(api(i, "invoke", dict(object_id=obj, method="getRemaining",
                                                          request_id=f"warm-{obj}-{i}", argument=None)))
                assert result["result"]["remaining"] == LIMIT

        before = owners()
        trigger = threading.Event()
        begin = threading.Barrier(LANES)
        metrics(dest, private, "before")
        origin = NOW()

        def move():
            if not trigger.wait(timeout=60):
                raise RuntimeError("no concurrent stream")
            if mode == "stable":
                return None
            target = "b" if before["subject"]["worker_id"] == "a" else "a"
            start_ns = NOW() - origin
            status, body = e2e.request(private[leader] + "/admin/move", dict(object_id="subject", target=target), admin_token)
            return dict(start_ns=start_ns, end_ns=NOW() - origin, status=status, body=body, target=target)

        def invoke(row, replica, stage):
            payload = dict(object_id=row["object"], request_id=row["id"], method="spend", argument={"amount": 1})
            calls = []
            for attempt in range(3 if stage != "audit" else 1):
                idx = (replica + attempt) % 2
                start_ns = NOW() - origin
                try:
                    status, raw = api(idx, "invoke", payload)
                    end_ns = NOW() - origin
                    body = json.loads(raw)
                    code = body.get("code", "OK" if status == 200 else "UNKNOWN")
                    value = body.get("result", {}).get("remaining")
                except (ValueError, OSError) as exc:
                    end_ns = NOW() - origin
                    status, code, value = 0, type(exc).__name__, None
                calls.append(dict(**row, stage=stage, attempt=attempt+1, replica=idx, start_ns=start_ns,
                                  end_ns=end_ns, status=status, code=code, remaining=value))
                if status not in (0, 503) or attempt == 2 or stage == "audit":
                    break
                time.sleep(0.010)
            return calls

        def stream(lane):
            rng = random.Random(seed * LANES + lane)
            obj = OBJECTS[lane % 2]
            calls = []
            begin.wait(timeout=30)
            for i in range(STEPS):
                if lane == 0 and i == 12:
                    trigger.set()
                row = dict(object=obj, id=f"id-{lane}-{i}")
                replica = rng.randrange(2)
                calls.extend(invoke(row, replica, "spend"))
                if i % 12 == 11:
                    calls.extend(invoke(row, 1 - replica, "repeat"))
            return calls

        with ThreadPoolExecutor(LANES + 1) as pool:
            moving = pool.submit(move)
            traffic = [call for lane in pool.map(stream, range(LANES)) for call in lane]
            window = moving.result()
        metrics(dest, private, "after")
        after = owners()
        before_audit = read()
        write_csv(dest / "traffic.csv", sorted(traffic, key=lambda x: x["start_ns"]))
        first_attempts = [x for x in traffic if x["stage"] == "spend" and x["attempt"] == 1]

        def replay(x):
            return invoke(dict(object=x["object"], id=x["id"]), 1 - x["replica"], "audit")[0]

        with ThreadPoolExecutor(LANES) as pool:
            writes = list(pool.map(replay, first_attempts))
        write_csv(dest / "audit.csv", writes)
        save(dest / "case.json", dict(seed=seed, mode=mode, leader=leader, move=window, before=before,
                                      after=after, read_before_audit=before_audit, read_after_audit=read()))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", required=True, type=Path)
    args = parser.parse_args()
    args.out.mkdir(parents=True, exist_ok=False)
    save(args.out / "environment.json", dict(git=output("git", "-C", str(ROUTING), "rev-parse", "HEAD"),
         go=output("go", "version"), python=platform.python_version(), system=platform.platform(),
         docker=output("docker", "version", "--format", "{{.Server.Version}}"), etcd_image=e2e.ETCD,
         args=sys.argv[1:], seeds=SEEDS, lanes=LANES, steps=STEPS, starting_balance=LIMIT))
    with tempfile.TemporaryDirectory(prefix="duro-move-") as work:
        binary = Path(work)
        for name in ("mock", "router"):
            subprocess.run(["go", "build", "-o", binary / name, "./cmd/" + name], cwd=ROUTING, check=True)
        for index, seed in enumerate(SEEDS):
            modes = ("stable", "move") if index % 2 == 0 else ("move", "stable")
            for mode in modes:
                dest = args.out / f"{seed}-{mode}"
                dest.mkdir()
                scenario(dest, binary, seed, mode)
                print(dest.name, flush=True)


if __name__ == "__main__":
    main()
