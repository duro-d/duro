"""Reconcile logical operations across warmup, sampling and resolution."""

import csv
import gzip
import json
import math
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor

INITIAL = 10**9


def trace(file):
    if file.exists():
        return gzip.open(file, "rt") if file.suffix == ".gz" else file.open()
    return file.with_suffix("").open()


def rows(file):
    with trace(file) as source:
        for i, obj, op, due, sent, end, codes, value in csv.reader(source):
            yield int(i), int(obj), op, int(due), int(sent), int(end), codes.split("+"), int(value)


def describe(file, seconds):
    outcomes, attempts = Counter(), Counter()
    timeline = [Counter() for _ in range(seconds)]
    latency, lag, objects = [], [], set()
    retries = duplicates = completed = 0
    for _, obj, op, due, sent, end, codes, value in rows(file):
        bucket = timeline[due // 1000000]
        if sent < 0:
            outcomes["missed"] += 1
            bucket["missed"] += 1
            continue
        objects.add(obj)
        attempts.update(codes)
        latency.append(end - due)
        lag.append(sent - due)
        kind = "ok" if value >= 0 else "domain" if "DOMAIN_REJECTED" in codes else "error"
        outcomes[kind] += 1
        bucket[kind] += 1
        if kind == "ok" and end <= seconds * 1000000:
            completed += 1
        if op == "invoke" and "duplicate" in file.name:
            duplicates += 1
        retries += len(codes) - 1

    def pct(series, p):
        return (
            round(sorted(series)[math.ceil(len(series) * p / 100) - 1] / 1000, 3)
            if series
            else None
        )

    return {
        "seconds": seconds,
        "offered": outcomes.total() / seconds,
        "sent": len(lag) / seconds,
        "attempts": attempts,
        "outcomes": outcomes,
        "retries": retries - duplicates,
        "duplicates": duplicates,
        "success": completed / seconds,
        "drained": outcomes["ok"] - completed,
        "touched": len(objects),
        "lag99": pct(lag, 99),
        "p50": pct(latency, 50),
        "p95": pct(latency, 95),
        "p99": pct(latency, 99),
        "maximum": pct(latency, 100),
        "timeline": timeline,
    }


def check_sequence(before, values, after):
    assert sorted(values) == list(range(before - len(values), before)), (before, len(values), after)
    assert before - len(values) == after, (before, len(values), after)


def history(files):
    """Include every scheduled ID and reject stale observations of prior acknowledgements."""
    values = defaultdict(list)
    reads = defaultdict(list)
    unresolved = []
    observed = {}
    for prefix, file in files:
        events = defaultdict(list)
        ids = set()
        for i, obj, op, due, sent, end, codes, value in rows(file):
            assert i not in ids, ("duplicate slot", prefix, i)
            ids.add(i)
            assert op == ("read" if i % 5 == 4 else "invoke")
            assert "INVALID" not in codes and "DOMAIN_REJECTED" not in codes, (i, codes)
            if sent < 0:
                assert codes == ["MISSED"] and end == value == -1
                continue
            assert end >= sent >= due and (value >= 0) == ("OK" in codes)
            if value >= 0:
                events[obj].append((sent, end, value))
                (reads if op == "read" else values)[obj].append(value)
            elif op == "invoke":
                unresolved.append((obj, prefix + str(i)))
        assert ids == set(range(len(ids))) and ids
        for obj, observations in events.items():
            # A completed read or spend bounds every later, non-overlapping read.
            latest = observed.get(obj, INITIAL)
            completions = sorted((end, v) for _, end, v in observations)
            pos = 0
            for sent, _, value in sorted(observations):
                while pos < len(completions) and completions[pos][0] < sent:
                    latest = min(latest, completions[pos][1])
                    pos += 1
                assert value <= latest, ("stale", obj, sent, value, latest)
            observed[obj] = min(v for _, v in completions)
    return values, reads, unresolved


def validate(recorded, balances, result):
    values, reads, unresolved = recorded
    assert not result["unresolved"]
    assert sorted(unresolved) == sorted((obj, rid) for obj, rid, _ in result["resolved"])
    for obj, _, value in result["resolved"]:
        values[obj].append(value)
    final = {int(obj): v for obj, v in result["final"].items()}
    assert final.keys() == balances.keys() and set(values).union(reads) <= final.keys()
    assert result["mutations"] == sum(map(len, values.values()))
    for obj, before in balances.items():
        check_sequence(before, values[obj], final[obj])
        assert all(final[obj] <= v <= before for v in reads[obj])
    balances.update(final)


def reconcile(lab, files, balances, iterations, seed, output):
    recorded = history(files)
    values, _, unresolved = recorded

    def resolve(pair):
        obj, rid = pair
        body = {
            "object_id": f"b{obj}",
            "request_id": rid,
            "method": "spend",
            "argument": {"iterations": iterations, "seed": seed},
        }
        return obj, rid, lab.call("invoke", body)["result"]["remaining"]

    def read(obj):
        data = lab.call("read", {"object_id": f"b{obj}"})["kv"]
        assert data["pad"] == "x" * 1000
        return obj, data["remaining"]

    result = {
        "resolved": [],
        "unresolved": len(unresolved),
        "mutations": sum(map(len, values.values())) + len(unresolved),
    }
    try:
        with ThreadPoolExecutor(8) as pool:
            # map() eagerly submits every job on Python 3.11. Stop dispatching
            # promptly if an unavailable owner prevents resolution.
            for start in range(0, len(unresolved), 8):
                for answer in pool.map(resolve, unresolved[start : start + 8]):
                    result["resolved"].append(answer)
                    result["unresolved"] -= 1
            result["final"] = dict(pool.map(read, balances))
    finally:
        if result["unresolved"]:
            result["pending"] = unresolved[len(result["resolved"]) :]
        output.write_text(json.dumps(result))
    validate(recorded, balances, result)


def examples(lab):
    from deploy import check

    check.API, check.ENV = lab.url, {"DURO_TOKEN": lab.token}
    check.contract()
    bid = {
        "object_id": "a",
        "request_id": "bid-3",
        "method": "bid",
        "argument": {"amount": 3, "bidder": "user-3"},
    }
    winner = {"bidder": "user-3", "price": 3, "closed": False}
    assert lab.call("invoke", bid)["result"] == winner
    close = {"object_id": "a", "request_id": "close", "method": "close", "argument": None}
    assert lab.call("invoke", close)["result"] == dict(winner, closed=True)
    late = dict(bid, request_id="late", argument={"amount": 4, "bidder": "user-4"})
    assert lab.call("invoke", late, 422, "DOMAIN_REJECTED") == lab.call(
        "invoke", late, 422, "DOMAIN_REJECTED"
    )
    assert lab.call("read", {"object_id": "a"})["kv"]["auction"] == dict(winner, closed=True)
    assert check.state() == 20 - 1
