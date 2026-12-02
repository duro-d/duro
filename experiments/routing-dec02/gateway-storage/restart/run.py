"""Replace every running gateway three times, keeping the state fixture and etcd alive."""
import argparse
import base64
from contextlib import ExitStack
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import platform
import secrets
import subprocess
import sys
import tempfile
import uuid

REV = "baa160191bc2dafde0b1d148db1c86a913eec05a"
sys.dont_write_bytecode = True


def command(*args, **kwargs):
    return subprocess.check_output(args, text=True, **kwargs).strip()


def docker(*args, **kwargs):
    return command("docker", *args, **kwargs)


def main(repo, out):
    if not __debug__:
        raise RuntimeError("assertions required")
    if command("git", "-C", repo, "rev-parse", "HEAD") != REV or command(
        "git", "-C", repo, "status", "--porcelain", "--", "routing", "api"
    ):
        raise ValueError(f"requires clean routing and api at {REV}")
    spec = importlib.util.spec_from_file_location("e2e", repo / "routing/e2e/run.py")
    e2e = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(e2e)
    out.mkdir(parents=True, exist_ok=False)
    env = dict(os.environ, DURO_TOKEN=secrets.token_urlsafe(),
               DURO_CONTROLLER_TOKEN=secrets.token_urlsafe())
    arch = docker("version", "--format", "{{.Server.Arch}}")
    report = {
        "source": REV, "docker_server": docker("version", "--format", "{{.Server.Version}}"),
        "go": command("go", "version"), "python": platform.python_version(),
        "GOOS": "linux", "GOARCH": arch, "CGO_ENABLED": "0", "etcd_image": e2e.ETCD,
        "workers": 1, "routers_alive_before_each_crash": 1, "assignment_lease": "120s",
        "policy": "hrw", "inputs": "fixed synthetic quota", "events": [],
    }

    def record(event, **fields):
        report["events"].append(dict(event=event, **fields))
        (out / "observations.json").write_text(json.dumps(report, indent=2) + "\n")

    with tempfile.TemporaryDirectory() as tmp, ExitStack() as cleanup:
        for name in ("router", "mock"):
            subprocess.run(["go", "build", "-o", Path(tmp) / name, "./cmd/" + name],
                           cwd=repo / "routing", check=True,
                           env=dict(os.environ, GOOS="linux", GOARCH=arch, CGO_ENABLED="0"))
        network = docker("network", "create", "duro-probe-" + uuid.uuid4().hex)
        cleanup.callback(docker, "network", "rm", network)

        def launch(*args):
            cid = docker("run", "-d", *args, env=env)
            cleanup.callback(docker, "rm", "-f", cid)
            return cid

        etcd = launch("--network", network, "-p", "127.0.0.1::2379", "-p", "127.0.0.1::8080",
                      "-p", "127.0.0.1::8081", e2e.ETCD, "/usr/local/bin/etcd", "--name=default",
                      "--data-dir=/tmp/duro-gateway-restart", "--listen-client-urls=http://0.0.0.0:2379",
                      "--advertise-client-urls=http://127.0.0.1:2379")

        def url(port):
            addr = docker("port", etcd, str(port) + "/tcp")
            assert addr.startswith("127.0.0.1:")
            return "http://" + addr

        public, private, dcs = [url(p) for p in (8080, 8081, 2379)]
        e2e.eventually(lambda: e2e.request(dcs + "/health")[0] == 200)

        def service(name, *args):
            return launch("--network", "container:" + etcd, "--read-only",
                          "--mount", f"type=bind,src={Path(tmp) / name},dst=/app,readonly",
                          "-e", "DURO_TOKEN", "-e", "DURO_CONTROLLER_TOKEN",
                          "--entrypoint", "/app", e2e.ETCD, *args)

        mock = service("mock", "-state-listen", "127.0.0.1:7100", "-workers", "a=127.0.0.1:7201",
                       "-admin-listen", "127.0.0.1:7300", "-etcd", "127.0.0.1:2379", "-lease", "120s")
        key = base64.b64encode(b"/duro/workers/a").decode()
        e2e.eventually(lambda: e2e.expect(e2e.request(dcs + "/v3/kv/range", {"key": key})).get("kvs"))
        record("dependencies", etcd=etcd[:12], mock=mock[:12])

        def metrics():
            status, body = e2e.request(private + "/metrics")
            assert status == 200
            samples = {}
            for line in body.splitlines():
                if line.startswith("duro_routing_cache_") or (
                    line.startswith("duro_routing_rpc_seconds_count{") and "/GetOwner" in line
                    and 'status="OK"' in line
                ):
                    sample, value = line.split()
                    samples[sample] = int(float(value))
            return samples

        def start_router(generation):
            cid = service("router", "-listen", "0.0.0.0:8080", "-private-listen", "0.0.0.0:8081",
                          "-advertise", "http://127.0.0.1:8081", "-state", "127.0.0.1:7100",
                          "-etcd", "127.0.0.1:2379", "-policy", "hrw")
            e2e.eventually(lambda: e2e.request(public + "/readyz")[0] == 204)
            e2e.eventually(lambda: 'duro_routing_is_controller{policy="hrw"} 1'
                           in e2e.request(private + "/metrics")[1].splitlines(), timeout=30)
            log = docker("logs", cid, stderr=subprocess.STDOUT)
            term = next(json.loads(l)["term"] for l in log.splitlines()
                        if l.startswith("{") and json.loads(l).get("msg") == "controller elected")
            ro = docker("inspect", "-f", "{{.HostConfig.ReadonlyRootfs}}", cid) == "true"
            mounts = [{"type": m["Type"], "dst": m["Destination"], "rw": m["RW"]}
                      for m in json.loads(docker("inspect", "-f", "{{json .Mounts}}", cid))]
            initial = metrics()
            assert ro and mounts == [{"type": "bind", "dst": "/app", "rw": False}]
            assert initial["duro_routing_cache_entries"] == 0
            record("start", generation=generation, container=cid[:12], registered_term=term,
                   read_only_rootfs=ro, mounts=mounts, initial_metrics=initial)
            return cid, term

        def api(step, op, payload, expected=None):
            code, raw = e2e.request(public + "/v1/" + op, payload, env["DURO_TOKEN"])
            body = json.loads(raw)
            record(step, op=op, object_id=payload.get("object_id"), request_id=payload.get("request_id"),
                   status=code, response=body)
            assert code == 200 and (expected is None or body == expected), (step, code, body)
            return body

        router, term = start_router(0)
        bundle = (repo / "routing/e2e/fixtures/quota.js").read_bytes()
        manifest = {"type": "quota", "version": "1", "runtime": "javascript-v8", "format": "esm",
                    "methods": ["spend", "getRemaining"], "sha256": hashlib.sha256(bundle).hexdigest()}
        api("register", "registerType", {"manifest": manifest, "bundle": base64.b64encode(bundle).decode()})

        for n in range(1, 4):
            obj = f"restart-quota-{n}"
            create = dict(object_id=obj, type="quota", version="1", input={"limit": 10}, request_id=f"init-{n}")
            debit = dict(object_id=obj, method="spend", argument={"amount": 3}, request_id=f"debit-{n}")
            ref = {"object_id": obj}
            api("create", "create", create, dict(object_id=obj, result=None))
            result = api("debit", "invoke", debit, {"result": {"remaining": 7}})
            api("before crash", "read", ref, {"kv": {"remaining": 7}})
            before = api("before crash description", "describe", ref)
            assert before["version"] == "1" and before["type"] == "quota"
            warm = metrics()
            assert warm["duro_routing_cache_entries"] >= 1
            docker("kill", "-s", "KILL", router)
            status = int(docker("wait", router))
            assert status == 137
            record("all gateways stopped", container=router[:12], exit_code=status,
                   signal="SIGKILL", warm_metrics=warm)
            new_router, new_term = start_router(n)
            assert new_router != router and new_term > term
            router, term = new_router, new_term
            api("cold read", "read", ref, {"kv": {"remaining": 7}})
            api("cold describe", "describe", ref, before)
            baseline = metrics()
            assert baseline["duro_routing_cache_entries"] == 0
            api("replay", "invoke", debit, result)
            cold = metrics()
            label = next(k for k in cold if "/GetOwner" in k)
            assert cold[label] == baseline.get(label, 0) + 1 and cold["duro_routing_cache_entries"] == 1
            record("cold route lookup", before=baseline, after=cold)
            second = dict(debit, request_id=f"next-{n}", argument={"amount": 2})
            api("distinct debit", "invoke", second, {"result": {"remaining": 5}})
            api("verify one effect per ID", "read", ref, {"kv": {"remaining": 5}})
        for cid in (etcd, mock):
            state = docker("inspect", "-f", "{{.State.Running}} {{.RestartCount}}", cid)
            assert state == "true 0"
            record("dependency stayed alive", container=cid[:12], state=state)
        record("passed", crashes=3)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("worktree", type=Path)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    main(args.worktree.resolve(), args.out.resolve())
