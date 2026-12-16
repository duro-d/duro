#!/usr/bin/env python3
"""Public API and crash tests. Only operate on a new, disposable Compose project."""
from concurrent.futures import ThreadPoolExecutor
import json
import os
from pathlib import Path
import secrets
import subprocess
import sys
import time
from urllib.parse import urlencode

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.dont_write_bytecode = True
from execution.e2e.router import package
from routing.e2e.run import eventually, expect, ports, request


def compose(*args, capture=False):
    return subprocess.run(["docker", "compose", "-f", "compose.yaml", "-p", PROJECT, *args],
                          cwd=ROOT, env=ENV, check=True, text=True,
                          stdout=subprocess.PIPE if capture else None).stdout


def mark(scenario, **values):
    print(json.dumps(dict(scenario=scenario, **values)), flush=True)


def api(op, body):
    return request(API + "/v1/" + op, body, ENV["DURO_TOKEN"])


def retry(op, body, timeout=30):
    def attempt():
        reply = api(op, body)
        if reply[0] == 503:
            assert json.loads(reply[1])["code"] in ("OVERLOADED", "UNAVAILABLE")
            return None
        return expect(reply)
    return eventually(attempt, timeout)


def spend(rid):
    return dict(object_id="q", request_id=rid, method="spend", argument={"amount": 1})


def state():
    return retry("read", {"object_id": "q"})["kv"]["remaining"]


def records(service):
    for line in compose("logs", "--no-color", "--no-log-prefix", service, capture=True).splitlines():
        if line.startswith("{"):
            yield json.loads(line)


def owner(rid):
    row = next(r for r in records("router") if r.get("request_id") == rid and r.get("code") == "OK"
               and r.get("worker_id"))
    for name in ("worker1", "worker2"):
        if any(r.get("operation") == "start" and r["worker_id"] == row["worker_id"] for r in records(name)):
            return name, row["epoch"]
    raise AssertionError(row)


def contract():
    expect(request(API + "/v1/read", {"object_id": "q"}), 401, "UNAUTHORIZED")
    for pkt in [package("quota", ["spend", "getRemaining"]),
                package("auction", ["bid", "close", "getSummary"]),
                package("probe", ["write"], b"""
export function init() {}
export const methods = {
  async write(ctx, mode) {
    await ctx.storage.put("a", null);
    await ctx.storage.put("b", 42);
    if (mode === "throw") throw Error("rollback");
    if (mode === "reject") ctx.reject("rollback");
    if (mode === "cycle") { const x = {}; x.x = x; return x; }
    if (mode === "timeout") for (;;) {}
    await ctx.storage.delete("b");
    return [(await ctx.storage.get("b")) === undefined, await ctx.storage.get("a")];
  }
};""")]:
        retry("registerType", pkt)
    for name, kind, value in [("q", "quota", {"limit": 20}), ("a", "auction", {"startPrice": 1}),
                              ("p", "probe", None)]:
        retry("create", dict(object_id=name, type=kind, version="1", input=value, request_id="init"))
    for mode, status, code in [("throw", 500, "INTERNAL_ERROR"), ("cycle", 500, "INTERNAL_ERROR"),
                               ("reject", 422, "DOMAIN_REJECTED"), ("timeout", 504, "EXECUTION_TIMEOUT")]:
        body = dict(object_id="p", request_id=mode, method="write", argument=mode)
        expect(api("invoke", body), status, code)
        assert expect(api("read", {"object_id": "p"}))["kv"] == {}
    saved = retry("invoke", dict(object_id="p", request_id="save", method="write", argument=None))
    assert saved["result"] == [True, None]
    assert retry("read", {"object_id": "p"})["kv"] == {"a": None}
    with ThreadPoolExecutor(8) as pool:
        copies = list(pool.map(lambda _: retry("invoke", spend("once")), range(8)))
    assert all(c["result"] == {"remaining": 19} for c in copies) and state() == 19
    expect(api("invoke", dict(spend("once"), argument={"amount": 2})), 409, "REQUEST_ID_CONFLICT")
    def bid(amount):
        body = dict(object_id="a", request_id=f"bid-{amount}", method="bid",
                    argument={"bidder": f"user-{amount}", "amount": amount})
        response = api("invoke", body)
        if response[0] == 422:
            expect(response, 422, "DOMAIN_REJECTED")
        else:
            assert expect(response)["result"]["price"] == amount
    with ThreadPoolExecutor(2) as pool:
        list(pool.map(bid, [2, 3]))
    assert retry("read", {"object_id": "a"})["kv"]["auction"]["price"] == 3
    mark("atomic rollback, null, deletion, concurrent bids and replay")


def overload():
    # One object, one waiting slot. A different object must still make progress.
    def slow(i):
        return api("invoke", dict(object_id="p", request_id=f"busy-{i}", method="write", argument="timeout"))
    with ThreadPoolExecutor(12) as pool:
        jobs = [pool.submit(slow, i) for i in range(12)]
        assert retry("invoke", spend("neighbor"))["result"]["remaining"] == 18
        outcomes = [job.result() for job in jobs]
    codes = [json.loads(body)["code"] for _, body in outcomes]
    assert "OVERLOADED" in codes and "EXECUTION_TIMEOUT" in codes, codes
    assert set(codes) <= {"EXECUTION_TIMEOUT", "OVERLOADED", "UNAVAILABLE"}, codes
    assert retry("read", {"object_id": "p"})["kv"] == {"a": None}
    assert retry("invoke", spend("before"))["result"]["remaining"] == 17
    mark("bounded queue", outcomes=codes)


def query(expr):
    resp = request(PROM + "/api/v1/query?" + urlencode({"query": expr}))
    return expect(resp)["data"]["result"]


def observe():
    eventually(lambda: len(query('up{job=~"duro-.+|patroni"} == 1')) == 7, 45)
    eventually(lambda: query('duro_storage_rpc_duration_seconds_count{method="CommitExecution",outcome="OK"} > 0'))
    assert query("duro_storage_ready == 1")
    eventually(lambda: query("duro_storage_database_stats_available == 1"))
    count = 0
    for uid in ("duro-routing-poc", "duro-worker", "duro-storage"):
        url = GRAFANA + "/api/dashboards/uid/" + uid
        eventually(lambda: request(url)[0] == 200, 30)
        panels = expect(request(url))["dashboard"]["panels"]
        assert panels
        for panel in panels:
            for target in panel["targets"]:
                query(target["expr"])
                count += 1
    event = next(r for r in records("router") if r.get("request_id") == "before" and r.get("worker_id"))
    assert any(r.get("request_id") == "before" and r.get("rpc") == "CommitExecution"
               and r["outcome"] == "OK" and r["worker_id"] == event["worker_id"]
               and r["epoch"] == event["epoch"] for r in records("storage"))
    mark("live dashboards", queries=count)


def recover():
    previous, epoch = owner("before")
    start = time.monotonic()
    compose("kill", previous)
    assert retry("invoke", spend("worker-loss"))["result"]["remaining"] == 16
    elapsed = time.monotonic() - start
    current, next_epoch = owner("worker-loss")
    assert current != previous and next_epoch > epoch and elapsed <= 30
    mark("owner loss", previous=previous, current=current, epoch=next_epoch, seconds=elapsed)
    compose("start", previous)
    assert retry("invoke", spend("once"))["result"]["remaining"] == 19 and state() == 16

    def primary():
        rows = query('patroni_primary{job="patroni"} == 1')
        if len(rows) == 1:
            return rows[0]["metric"]["instance"].split(":")[0]
    old = eventually(primary)
    assert old in ("pg1", "pg2", "pg3")
    start = time.monotonic()
    compose("kill", old)
    assert retry("invoke", spend("primary-loss"), 60)["result"]["remaining"] == 15
    elapsed = time.monotonic() - start
    new = eventually(lambda: (p := primary()) and p != old and p)
    assert elapsed <= 60 and state() == 15
    mark("primary loss", previous=old, current=new, seconds=elapsed)
    compose("start", old)
    eventually(lambda: len(query('patroni_postgres_running{job="patroni"} == 1')) == 3, 90)
    compose("down")
    compose("up", "--no-build", "--wait", "--wait-timeout", "200")
    assert retry("invoke", spend("primary-loss"))["result"]["remaining"] == 15
    assert state() == 15
    assert retry("invoke", spend("restart"))["result"]["remaining"] == 14
    assert retry("read", {"object_id": "p"})["kv"] == {"a": None}
    bid = dict(object_id="a", request_id="bid-3", method="bid", argument={"bidder": "user-3", "amount": 3})
    assert retry("invoke", bid)["result"]["price"] == 3
    assert retry("read", {"object_id": "a"})["kv"]["auction"]["price"] == 3
    mark("persistent restart", remaining=state())


if __name__ == "__main__":
    if not __debug__:
        sys.exit("Run without Python optimization so that assertions are enabled")
    PROJECT = "duro-check-" + secrets.token_hex(6)
    public, prom, grafana = [a.split(":")[1] for a in ports(3)]
    API, PROM, GRAFANA = [f"http://127.0.0.1:{port}" for port in (public, prom, grafana)]
    ENV = dict(os.environ, DURO_PORT=public, DURO_PROMETHEUS_PORT=prom, DURO_GRAFANA_PORT=grafana,
               DURO_TOKEN=secrets.token_hex(24), DURO_CONTROLLER_TOKEN=secrets.token_hex(24),
               DURO_STORAGE_LOG_LEVEL="debug", DURO_OBJECT_QUEUE="1", DURO_QUEUE="1000",
               DURO_SLOTS="4", DURO_POLICY="hrw")
    try:
        compose("up", "--build", "--wait", "--wait-timeout", "240")
        contract()
        overload()
        observe()
        recover()
    except Exception:
        compose("logs", "--no-color", "--tail", "40")
        raise
    finally:
        compose("down", "--volumes", "--rmi", "local")
