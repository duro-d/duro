"""Verify completed runs and emit per-run data and descriptive statistics."""

import argparse
import json
import random
from collections import Counter
from datetime import datetime
from pathlib import Path
from statistics import median


def read(path):
    return json.loads(path.read_text())


def describe(directory, policy, seed):
    result = read(directory / "exit.json")
    row = {"policy": policy, "seed": seed, "exit": result["exit"]}
    if result["exit"]:
        return row
    meta = read(directory / "run.json")
    if (meta["policy"], meta["seed"]) != (policy, seed):
        raise ValueError(f"{directory}: run metadata differs from the requested case")
    order = ["follower", "leader"]
    random.Random(meta["seed"]).shuffle(order)
    row["create_submission_order"] = order
    scenarios = read(directory / "scenarios.json")
    assert len(scenarios) == 6, directory
    move = next(s for s in scenarios if "old" in s)
    last = next(s for s in scenarios if "recovery_seconds" in s)
    owners = [move["old"], move["new"], last["owner"]]
    assert [o["epoch"] for o in owners] == [1, 2, 3], directory
    assert owners[0]["worker_id"] != owners[1]["worker_id"], directory
    assert owners[0]["worker_id"] == owners[2]["worker_id"], directory

    events = []
    for path in (directory / "router0.log", directory / "router1.log"):
        for line in path.read_text().splitlines():
            event = json.loads(line)
            events.append(dict(event, router=path.stem))
    elected = sorted(
        (e for e in events if e["msg"] == "controller elected"), key=lambda e: e["time"]
    )
    assert len(elected) == 2 and elected[0]["router"] != elected[1]["router"], directory
    terms = [e["term"] for e in elected]
    assert terms[0] < terms[1], directory
    faults = [
        json.loads(line)
        for line in (directory / "faults.jsonl").read_text().splitlines()
    ]
    retry = {}
    for request in ("precommit", "postcommit"):
        replies = sorted(
            (e for e in events if e.get("request_id") == request),
            key=lambda e: e["time"],
        )
        assert [e["code"] for e in replies] == ["UNAVAILABLE", "OK"], directory
        (fault,) = [f for f in faults if f["kind"] == request]
        end = datetime.fromisoformat(replies[1]["time"]).timestamp()
        retry[f"{request}_ms"] = round((end - fault["time"]) * 1000, 3)
        assert retry[f"{request}_ms"] >= 0, directory
    calls = [e for e in events if e.get("request_id") == "after-failure"]
    ok = [e for e in calls if e["code"] == "OK"]
    assert len(ok) == 2 and all(
        e["epoch"] == 3 and e["worker_id"] == owners[2]["worker_id"] for e in ok
    ), directory
    assert (directory / "metrics.txt").is_file(), directory
    times = read(directory / "election-clock.json")
    election = (times["observed_controller_ns"] - times["kill_ns"]) / 1e9
    assert 0 < election, directory
    return {
        **row,
        **retry,
        "election_s": round(election, 6),
        "owner_recovery_s": last["recovery_seconds"],
        "controllers": [e["router"] for e in elected],
        "terms": terms,
        "owners": owners,
        "after_failure_responses": dict(Counter(e["code"] for e in calls)),
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("raw", type=Path, nargs="+")
    args = parser.parse_args()
    rows = []
    for raw in args.raw:
        for seed in read(raw / "config.json")["seeds"]:
            for policy in ("hrw", "load"):
                rows.append(describe(raw / f"{policy}-{seed}", policy, seed))
    stats = {}
    for policy in ("hrw", "load"):
        passed = [r for r in rows if r["policy"] == policy and r["exit"] == 0]
        metrics = {}
        if passed:
            for key in (
                "election_s",
                "owner_recovery_s",
                "precommit_ms",
                "postcommit_ms",
            ):
                samples = [r[key] for r in passed]
                metrics[key] = {
                    "min": min(samples),
                    "median": median(samples),
                    "max": max(samples),
                }
        stats[policy] = {
            "runs": sum(r["policy"] == policy for r in rows),
            "passed": len(passed),
            **metrics,
        }
    print(json.dumps({"statistics": stats, "runs": rows}, indent=2))
    return int(any(row["exit"] for row in rows))


if __name__ == "__main__":
    raise SystemExit(main())
