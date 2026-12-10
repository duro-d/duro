"""Probe the Consul KV/session API on one network-isolated dev server."""
import argparse
import json
import platform
import subprocess
import time
from pathlib import Path

IMAGE = "hashicorp/consul:1.22.0@sha256:117f1fdd7cd6d84069fa0f69a0c0804b5b3bf9a30450d2143d5817b78ce757b6"
FLAGS = ["agent", "-dev", "-node=probe", "-bind=127.0.0.1", "-client=127.0.0.1"]
LOCK = "/v1/kv/probe/leader"


def docker(*args):
    return subprocess.check_output(["docker", *args], text=True, timeout=60).rstrip()


def probe(cid, out):
    aliases = {}
    started = time.monotonic()
    report = {
        "image": IMAGE, "docker_server": docker("version", "--format", "{{.Server.Version}}"),
        "python": platform.python_version(), "network": "none", "command": FLAGS,
        "consul": docker("exec", cid, "consul", "version"), "events": [],
    }

    def request(label, method, path, body=None, alias=None):
        args = ["exec", cid, "curl", "-sS", "--max-time", "5", "-X", method,
                "-w", "\\n%{http_code}", "http://127.0.0.1:8500" + path]
        if body is not None:
            args += ["-H", "Content-Type: application/json", "--data-binary",
                     json.dumps(body) if isinstance(body, dict) else body]
        raw, status = docker(*args).rsplit("\n", 1)
        if alias:
            aliases[json.loads(raw)["ID"]] = alias
        safe = json.dumps(dict(path=path, body=body, response=raw), ensure_ascii=False)
        for sid, name in aliases.items():
            safe = safe.replace(sid, "session-" + name)
        report["events"].append(dict(step=label, elapsed_s=round(time.monotonic() - started, 3),
                                     status=int(status), **json.loads(safe)))
        return int(status), json.loads(raw) if raw else None

    def session(name, behavior="release", ttl="60s"):
        params = dict(Name=name, TTL=ttl, Behavior=behavior, LockDelay="0s", Checks=[])
        status, response = request(name, "PUT", "/v1/session/create", params, alias=name)
        assert status == 200
        return response["ID"]

    def write(label, path, value=None, expected=True):
        assert request(label, "PUT", path, value) == (200, expected)

    def holder(label, expect_session):
        status, rows = request(label, "GET", LOCK + "?consistent")
        assert status == 200 and rows[0].get("Session") == expect_session
        return rows[0]

    for _ in range(100):
        try:
            if request("leader available", "GET", "/v1/status/leader")[1]:
                break
        except subprocess.CalledProcessError:
            pass
        time.sleep(0.1)
    else:
        raise RuntimeError("no Consul leader")

    a, b = session("a"), session("b")
    write("a acquires", LOCK + "?acquire=" + a, "a")
    first = holder("a owns", a)
    write("b contends", LOCK + "?acquire=" + b, "b", False)
    assert holder("unchanged", a) == first
    write("a updates value", LOCK + "?acquire=" + a, "updated")
    updated = holder("same holding", a)
    assert updated["LockIndex"] == first["LockIndex"] and updated["ModifyIndex"] > first["ModifyIndex"]
    write("a releases", LOCK + "?release=" + a, "")
    holder("vacant", None)
    write("b acquires", LOCK + "?acquire=" + b, "b")
    second = holder("b owns", b)
    assert second["LockIndex"] > first["LockIndex"] and second["ModifyIndex"] > updated["ModifyIndex"]
    write("destroy leader", "/v1/session/destroy/" + b)
    holder("automatically released", None)
    write("a takes over", LOCK + "?acquire=" + a, "a")
    third = holder("new holding", a)
    assert third["LockIndex"] > second["LockIndex"]
    write("a releases before removal", LOCK + "?release=" + a, "")
    assert request("delete lock key", "DELETE", LOCK) == (200, True)
    write("recreate lock", LOCK + "?acquire=" + a, "a")
    reused = holder("recreated key", a)
    assert reused["LockIndex"] == first["LockIndex"] and reused["ModifyIndex"] > third["ModifyIndex"]

    prefix = "/v1/kv/probe/workers/"
    for name in ("explicit", "expiry"):
        w = session(name, "delete", "10s")
        write("register " + name, prefix + name + "?acquire=" + w, "worker-" + name)
        status, rows = request("discover " + name, "GET", prefix + "?recurse&consistent")
        assert status == 200 and rows[0]["Session"] == w
        before_invalidation = time.monotonic()
        if name == "explicit":
            write("destroy registration", "/v1/session/destroy/" + w)
        else:
            assert request("renew once", "PUT", "/v1/session/renew/" + w)[0] == 200
        since = time.monotonic()
        while True:
            status, _ = request("check " + name, "GET", prefix + "?recurse&consistent")
            if status == 404:
                break
            assert status == 200 and time.monotonic() - since < 60
            time.sleep(0.5)
        if name == "expiry":
            assert time.monotonic() - before_invalidation >= 10
        report[name + "_missing_observed_s"] = round(time.monotonic() - since, 3)
    out.write_text(json.dumps(report, indent=2) + "\n")


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("assertions required")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", type=Path, required=True)
    target = parser.parse_args().out
    target.mkdir(parents=True, exist_ok=False)
    container = docker("run", "--rm", "-d", "--network", "none", IMAGE, *FLAGS)
    try:
        probe(container, target / "observations.json")
    finally:
        docker("rm", "-f", container)
