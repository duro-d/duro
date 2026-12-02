"""Measure Duro requests while only the elected router loses access to etcd."""

import argparse
import asyncio
import base64
import hashlib
import importlib.util
import json
import os
import platform
import secrets
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request
import uuid
from collections import Counter
from contextlib import ExitStack
from datetime import datetime, timezone
from pathlib import Path

sys.dont_write_bytecode = True
ROOT = Path(__file__).resolve().parents[3]
spec = importlib.util.spec_from_file_location("e2e", ROOT / "routing/e2e/run.py")
e2e = importlib.util.module_from_spec(spec)
spec.loader.exec_module(e2e)
CLOCK = time.monotonic
LIMIT = 10000
WINDOW = 14
POLL = 0.25
BUDGET_MS = 450


def save(path, data):
    path.write_text(json.dumps(data, ensure_ascii=False, indent=2) + "\n")


def output(*args):
    return subprocess.check_output(args, text=True).strip()


class Gate:
    """One loopback-only TCP endpoint for the router's sole configured etcd address."""

    def __init__(self, target):
        self.target = target
        self.open = True
        self.connections = set()
        self.rejected = 0

    async def start(self):
        self.server = await asyncio.start_server(self.handle, "127.0.0.1", 0)
        return "127.0.0.1:" + str(self.server.sockets[0].getsockname()[1])

    def disconnect(self):
        self.open = False
        for writer in self.connections:
            writer.transport.abort()

    async def close(self):
        self.server.close()
        self.disconnect()
        await self.server.wait_closed()

    async def handle(self, reader, writer):
        if not self.open:
            self.rejected += 1
            writer.close()
            return
        self.connections.add(writer)
        writers = [writer]
        tasks = []

        async def copy(source, dest):
            while data := await source.read(65536):
                dest.write(data)
                await dest.drain()

        try:
            upstream, other = await asyncio.open_connection("127.0.0.1", self.target)
            writers.append(other)
            self.connections.add(other)
            if self.open and not writer.is_closing():
                tasks = [
                    asyncio.create_task(copy(reader, other)),
                    asyncio.create_task(copy(upstream, writer)),
                ]
                await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
        except OSError:
            pass
        finally:
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            for stream in writers:
                self.connections.discard(stream)
                stream.close()


def http(url, body=None, token=None):
    data = None if body is None else json.dumps(body).encode()
    headers = {"Content-Type": "application/json"}
    if token:
        headers.update({"Authorization": "Bearer " + token, "Duro-Timeout-Ms": str(BUDGET_MS)})
    req = urllib.request.Request(url, data=data, headers=headers)
    try:
        try:
            response = e2e.HTTP.open(req, timeout=1.5)
        except urllib.error.HTTPError as error:
            response = error
        with response:
            raw = response.read().decode()
            return response.status, raw
    except OSError as error:
        return 0, str(error)


def packet():
    bundle = (ROOT / "routing/e2e/fixtures/quota.js").read_bytes()
    manifest = {
        "type": "quota",
        "version": "1",
        "runtime": "javascript-v8",
        "format": "esm",
        "methods": ["spend", "getRemaining"],
        "sha256": hashlib.sha256(bundle).hexdigest(),
    }
    return {"manifest": manifest, "bundle": base64.b64encode(bundle).decode()}


def create(obj):
    return {
        "object_id": obj,
        "request_id": "create-" + obj,
        "type": "quota",
        "version": "1",
        "input": {"limit": LIMIT},
    }


async def trial(out, binaries, fault, first, lease_seconds):
    out.mkdir()
    with ExitStack() as stack:
        journal = stack.enter_context((out / "events.jsonl").open("w"))
        origin = CLOCK()

        def elapsed():
            return round(CLOCK() - origin, 6)

        def record(kind, **fields):
            row = dict(t=elapsed(), kind=kind, **fields)
            print(json.dumps(row), file=journal, flush=True)
            return row

        def docker(*args):
            record("docker", argv=args)
            return output("docker", *args)

        env = dict(
            os.environ, DURO_TOKEN=secrets.token_urlsafe(), DURO_CONTROLLER_TOKEN=secrets.token_urlsafe()
        )

        def launch(name, program, *args):
            log = stack.enter_context((out / (name + ".log")).open("w"))
            p = subprocess.Popen([binaries / program, *args], env=env, stdout=log, stderr=log)
            stack.callback(e2e.stop, p)
            record("process", name=name, pid=p.pid, argv=[program, *args])
            return p

        net = "duro-router-link-" + uuid.uuid4().hex[:12]
        docker("network", "create", net)
        stack.callback(docker, "network", "rm", net)
        cluster = ",".join(f"e{i}=http://e{i}:2380" for i in range(3))
        endpoints = []
        for i in range(3):
            node = f"e{i}"
            cid = docker(
                "run",
                "-d",
                "--network",
                net,
                "--network-alias",
                node,
                "-p",
                "127.0.0.1::2379",
                e2e.ETCD,
                "/usr/local/bin/etcd",
                "--name",
                node,
                "--data-dir",
                "/tmp/etcd",
                "--listen-peer-urls",
                "http://0.0.0.0:2380",
                "--initial-advertise-peer-urls",
                f"http://{node}:2380",
                "--listen-client-urls",
                "http://0.0.0.0:2379",
                "--advertise-client-urls",
                f"http://{node}:2379",
                "--initial-cluster",
                cluster,
                "--initial-cluster-token",
                net,
            )
            stack.callback(docker, "rm", "-f", "-v", cid)
            endpoints.append(docker("port", cid, "2379/tcp"))
        for addr in endpoints:
            e2e.eventually(lambda addr=addr: http("http://" + addr + "/health")[0] == 200, timeout=30)

        def statuses(when):
            records = []
            for addr in endpoints:
                code, body = http("http://" + addr + "/v3/maintenance/status", {})
                assert code == 200, (addr, code, body)
                records.append(json.loads(body))
            assert len({r["header"]["member_id"] for r in records}) == 3
            assert len({r["leader"] for r in records}) == 1 and int(records[0]["leader"]) > 0
            return record("etcd", when=when, status=records)

        statuses("initial")
        state, worker, admin, *ports = e2e.ports(7)
        public, peer = ports[:2], ports[2:]
        launch(
            "mock",
            "mock",
            "-state-listen",
            state,
            "-workers",
            "a=" + worker,
            "-admin-listen",
            admin,
            "-etcd",
            endpoints[0],
            "-lease",
            f"{lease_seconds}s",
        )
        gates = [Gate(int(addr.split(":")[1])) for addr in endpoints[:2]]
        gated = [await gate.start() for gate in gates]
        procs = {}
        for i in (first, 1 - first):
            procs[i] = launch(
                "router" + str(i),
                "router",
                "-listen",
                public[i],
                "-private-listen",
                peer[i],
                "-state",
                state,
                "-etcd",
                gated[i],
            )

        async def query(addr, route, body=None, token=None):
            return await asyncio.to_thread(http, "http://" + addr + route, body, token)

        async def owners(when):
            for i in (0, 1):
                code, body = await query(admin, f"/owner?object_id=hot-{i}")
                record(
                    "owner",
                    when=when,
                    object_id=f"hot-{i}",
                    status=code,
                    result=json.loads(body) if code == 200 else body.strip(),
                )

        async def roles():
            async def sample(i):
                start = elapsed()
                code, body = await query(peer[i], "/metrics")
                gauge, count = -1, 0
                for line in body.splitlines():
                    if line.startswith("duro_routing_is_controller{"):
                        gauge = int(line.split()[-1])
                    if (
                        line.startswith("duro_routing_rpc_seconds_count{")
                        and "/RegisterControllerTerm" in line
                        and 'status="OK"' in line
                    ):
                        count = int(line.split()[-1])
                return {
                    "router": i,
                    "start": start,
                    "end": elapsed(),
                    "http": code,
                    "gauge": gauge,
                    "register_ok": count,
                }

            return record("roles", samples=await asyncio.gather(*[sample(i) for i in range(2)]))

        async def api(i, op, payload, phase):
            start = elapsed()
            status, body = await query(public[i], "/v1/" + op, payload, env["DURO_TOKEN"])
            try:
                reply = json.loads(body)
            except ValueError:
                reply = body
            return record(
                "api",
                start=start,
                phase=phase,
                router=i,
                op=op,
                status=status,
                object_id=payload.get("object_id"),
                request_id=payload.get("request_id"),
                reply=reply,
            )

        async def wait_roles():
            for _ in range(150):
                samples = (await roles())["samples"]
                if sorted(s["gauge"] for s in samples) == [0, 1]:
                    return next(s["router"] for s in samples if s["gauge"] == 1)
                await asyncio.sleep(0.1)
            raise RuntimeError("no elected controller")

        async def candidates(when):
            key = b"/duro/controllers/"
            code, body = await query(
                endpoints[0],
                "/v3/kv/range",
                {
                    "key": base64.b64encode(key).decode(),
                    "range_end": base64.b64encode(key[:-1] + b"0").decode(),
                },
            )
            assert code == 200
            members = []
            for kv in json.loads(body).get("kvs", []):
                url = base64.b64decode(kv["value"]).decode()
                members.append(
                    {"router": peer.index(url.removeprefix("http://")), "term": int(kv["create_revision"])}
                )
            return record("candidates", when=when, members=sorted(members, key=lambda x: x["term"]))

        async def wait_candidates(n, when):
            for _ in range(180):
                row = await candidates(when)
                if len(row["members"]) == n:
                    return row["members"]
                await asyncio.sleep(0.15)
            raise RuntimeError("election membership did not converge")

        rows = []
        role_samples = []
        stopped = asyncio.Event()

        async def monitor():
            while not stopped.is_set():
                role_samples.append(await roles())
                await asyncio.sleep(0.1)

        async def window(phase, duration):
            start = CLOCK()
            index = 0
            while CLOCK() - start < duration:
                calls = []
                for i in (0, 1):
                    name = f"{phase}-{index}-{i}"
                    calls.extend(
                        [
                            api(i, "create", create("new-" + name), phase),
                            api(
                                i,
                                "invoke",
                                {
                                    "object_id": "hot-" + str(i),
                                    "method": "spend",
                                    "argument": {"amount": 1},
                                    "request_id": name,
                                },
                                phase,
                            ),
                            api(i, "read", {"object_id": "hot-" + str(i)}, phase),
                        ]
                    )
                rows.extend(await asyncio.gather(*calls))
                index += 1
                await asyncio.sleep(POLL)

        try:
            old = await wait_roles()
            new = 1 - old
            members = await wait_candidates(2, "initial")
            assert members[0]["router"] == old

            async def setup(i, op, payload, expected):
                deadline = CLOCK() + 12
                while True:
                    row = await api(i, op, payload, "setup")
                    if row["status"] == 200 and row["reply"] == expected:
                        return
                    if row["status"] != 503 or CLOCK() >= deadline:
                        raise AssertionError(f"fixture setup failed: {row}")
                    await asyncio.sleep(0.1)

            bundle = packet()
            await setup(
                old,
                "registerType",
                bundle,
                {"type": "quota", "version": "1", "sha256": bundle["manifest"]["sha256"]},
            )
            for i in (0, 1):
                obj = f"hot-{i}"
                await setup(i, "create", create(obj), {"object_id": obj, "result": None})
                await setup(i, "read", {"object_id": obj}, {"kv": {"remaining": LIMIT}})
            monitor_task = asyncio.create_task(monitor())
            try:
                await window("stable", 2)
                assert all(row["status"] == 200 for row in rows)
                await owners("before-cut")
                assert gates[old].connections
                start = record(
                    "cut" if fault else "control-start",
                    old=old,
                    active_connections=len(gates[old].connections) // 2,
                )["t"]
                if fault:
                    gates[old].disconnect()
                await window("during", WINDOW)
                await owners("before-reconnect")
                current = await candidates("before-reconnect")
                statuses("before-reconnect")
                if fault:
                    assert current["members"] == members[1:]
                    result = await asyncio.to_thread(
                        subprocess.run,
                        [binaries / "probe", "-address", state, "-old-term", str(members[0]["term"])],
                        check=False,
                        capture_output=True,
                        text=True,
                        timeout=4,
                    )
                    record(
                        "old-term-probe",
                        term=members[0]["term"],
                        exit=result.returncode,
                        stderr=result.stderr,
                        expected="ERROR_CODE_STALE_CONTROLLER",
                    )
                    result.check_returncode()
                reconnect = record("reconnect" if fault else "control-end", rejected=gates[old].rejected)[
                    "t"
                ]
                gates[old].open = True
                await window("after", 2.5)
                rejoined = await wait_candidates(2, "rejoin")
                await window("rejoined", 2)
            finally:
                stopped.set()
                await monitor_task
            assert all(p.poll() is None for p in procs.values())
            assert all(row["status"] == 200 for row in rows if row["phase"] == "rejoined")
            final = {}
            for i in (0, 1):
                effects = [r for r in rows if r["op"] == "invoke" and r["router"] == i]
                ack = [r for r in effects if r["status"] == 200]
                assert len({r["request_id"] for r in effects}) == len(effects)
                balances = [r["reply"]["result"]["remaining"] for r in ack]
                assert balances == sorted(set(balances), reverse=True)
                latest = ack[-1]
                replay = await api(
                    1 - i,
                    "invoke",
                    {
                        "object_id": f"hot-{i}",
                        "method": "spend",
                        "argument": {"amount": 1},
                        "request_id": latest["request_id"],
                    },
                    "verify",
                )
                assert replay["reply"] == latest["reply"]
                read = await api(i, "read", {"object_id": f"hot-{i}"}, "verify")
                before_retry = read["reply"]["kv"]["remaining"]
                assert LIMIT - len(effects) <= before_retry <= LIMIT - len(ack)
                for uncertain in (r for r in effects if r["status"] != 200):
                    retry = await api(
                        1 - i,
                        "invoke",
                        {
                            "object_id": f"hot-{i}",
                            "method": "spend",
                            "argument": {"amount": 1},
                            "request_id": uncertain["request_id"],
                        },
                        "retry",
                    )
                    assert retry["status"] == 200
                for j in (0, 1):
                    read = await api(j, "read", {"object_id": f"hot-{i}"}, "verify")
                    assert read["reply"]["kv"]["remaining"] == LIMIT - len(effects)
                code, body = await query(admin, "/owner?object_id=hot-" + str(i))
                assert code == 200 and json.loads(body)["epoch"] >= 1
                final[i] = {
                    "attempts": len(effects),
                    "acknowledged": len(ack),
                    "remaining": LIMIT - len(effects),
                    "remaining_before_retry": before_retry,
                    "owner_epoch": json.loads(body)["epoch"],
                }
            created = Counter()
            for row in [r for r in rows if r["op"] == "create"]:
                read = await api(1 - row["router"], "read", {"object_id": row["object_id"]}, "reconcile")
                if read["status"] == 200:
                    assert read["reply"]["kv"]["remaining"] == LIMIT
                else:
                    assert read["status"] == 404 and read["reply"]["code"] == "NOT_FOUND"
                if row["status"] == 200:
                    assert read["status"] == 200 and row["reply"]["object_id"] == row["object_id"]
                created[f"create_{row['status']}_read_{read['status']}"] += 1
            leaders = {}
            for i in (0, 1):
                events = [
                    json.loads(line)
                    for line in (out / f"router{i}.log").read_text().splitlines()
                    if line.startswith("{")
                ]
                leaders[i] = [e["term"] for e in events if e.get("msg") == "controller elected"]
            old_term = members[0]["term"]
            assert leaders[old] == [old_term]
            summaries = []
            for phase in ("stable", "during", "after", "rejoined"):
                for i in (old, new):
                    for op in ("create", "invoke", "read"):
                        group = [r for r in rows if (r["phase"], r["router"], r["op"]) == (phase, i, op)]
                        counts = Counter(str(r["status"]) for r in group)
                        summaries.append(
                            {
                                "phase": phase,
                                "role": "old" if i == old else "peer",
                                "op": op,
                                "status": dict(counts),
                            }
                        )
            summary = {
                "fault": fault,
                "initial_router": old,
                "initial_term": old_term,
                "seconds": reconnect - start,
                "initial_candidates": members,
                "disconnected_candidates": current["members"],
                "rejoined_candidates": rejoined,
                "elected_terms": leaders,
                "status_counts": summaries,
                "reconciled_creates": dict(created),
                "objects": final,
            }
            if fault:
                new_term = members[1]["term"]
                assert current["members"] == [{"router": new, "term": new_term}]
                assert leaders[new] == [new_term] and new_term > old_term and rejoined[1]["router"] == old
                ready = next(
                    s["samples"][new]
                    for s in role_samples
                    if s["t"] >= start
                    and s["samples"][new]["gauge"] == 1
                    and s["samples"][new]["register_ok"] >= 1
                )
                first_create = next(
                    r
                    for r in rows
                    if r["phase"] == "during"
                    and r["router"] == new
                    and r["op"] == "create"
                    and r["status"] == 200
                    and r["start"] >= ready["end"]
                )
                assert gates[old].rejected > 0
                summary.update(
                    new_term=new_term,
                    observed_new_controller_s=ready["end"] - start,
                    first_confirmed_new_create_s=first_create["t"] - start,
                    first_confirmed_new_create_id=first_create["request_id"],
                )
            else:
                assert current["members"] == rejoined == members and leaders[new] == []
            save(out / "summary.json", summary)
        finally:
            for gate in gates:
                await gate.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--runs", type=int, default=3)
    parser.add_argument("--lease-seconds", type=int, default=120)
    args = parser.parse_args()
    if not __debug__ or min(args.runs, args.lease_seconds) < 1:
        raise ValueError("use normal Python with at least one fault trial")
    out = args.out.resolve()
    out.mkdir(parents=True, exist_ok=False)
    save(
        out / "environment.json",
        {
            "start": datetime.now(timezone.utc).isoformat(),
            "git": output("git", "-C", ROOT, "rev-parse", "HEAD"),
            "go": output("go", "version"),
            "docker_server": output("docker", "version", "--format", "{{.Server.Version}}"),
            "etcd": e2e.ETCD,
            "python": platform.python_version(),
            "os": platform.platform(),
            "argv": sys.argv[1:],
            "seed": None,
            "inputs": "fixed quota, per-phase monotonic IDs, unique resources per trial",
            "windows_s": [2, WINDOW, 2.5, 2],
            "budget_ms": BUDGET_MS,
            "http_timeout_s": 1.5,
            "poll_delay_s": POLL,
            "policy": "hrw",
            "assignment_ttl_s": args.lease_seconds,
            "session_ttl_s": 6,
        },
    )
    with tempfile.TemporaryDirectory() as temp:
        for name, package in (("router", "./cmd/router"), ("mock", "./cmd/mock"), ("probe", "./e2e/probe")):
            subprocess.run(
                ["go", "build", "-o", Path(temp) / name, package], cwd=ROOT / "routing", check=True
            )
        for i in range(args.runs + 1):
            name = "control" if i == 0 else f"fault-{i}"
            print(name, flush=True)
            asyncio.run(trial(out / name, Path(temp), i != 0, i % 2, args.lease_seconds))


if __name__ == "__main__":
    main()
