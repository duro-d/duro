"""Reconcile per-ID replies, owner generations and process counters from a run."""
import argparse
import csv
import json
import math
import re
from collections import Counter, defaultdict
from pathlib import Path


def save_csv(path, rows):
    with path.open("w", newline="") as out:
        writer = csv.DictWriter(out, fieldnames=rows[0], lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)


def load_csv(path):
    with path.open() as file:
        rows = list(csv.DictReader(file))
    for row in rows:
        for key in ("attempt", "replica", "status", "start_ns", "end_ns", "remaining"):
            row[key] = int(row[key]) if row[key] else None
    return rows


def percentiles(ns, prefix):
    durations = sorted(ns)
    return {f"{prefix}_p{p}_ms": round(durations[math.ceil(p * len(ns) / 100) - 1] / 1e6, 3)
            for p in (50, 95, 99)}


def counters(dest, stage, replica):
    lines = (dest / f"metrics-{stage}-{replica}.txt").read_text().splitlines()
    result = {}
    for key, pattern in (
        ("get_owner", r'duro_routing_rpc_seconds_count\{method="/duro.v1.PlacementService/GetOwner",status="[^"]+"\}'),
        ("stale", "duro_routing_cache_stale_total"),
    ):
        result[key] = sum(int(float(m.group(1))) for line in lines if (m := re.fullmatch(pattern + r" (\S+)", line)))
    return result


def events(dest, replica):
    rows = []
    for line in (dest / f"router{replica}.log").read_text().splitlines():
        e = json.loads(line)
        if e.get("operation") == "read":  # read before starting the out-of-window audit
            return rows
        if e.get("operation") == "invoke" and e["request_id"].startswith("id-"):
            rows.append(e)
    raise ValueError(f"{dest}: no end of the observation window in router{replica}.log")


def summarize(raw, dest):
    config = json.loads((raw / "environment.json").read_text())
    limit, lanes, steps = (config[k] for k in ("starting_balance", "lanes", "steps"))
    stats, replicas, failures = [], [], []
    for seed in config["seeds"]:
        for mode in ("stable", "move"):
            folder = raw / f"{seed}-{mode}"
            case = json.loads((folder / "case.json").read_text())
            window = case["move"]
            traffic = load_csv(folder / "traffic.csv")
            audit = load_csv(folder / "audit.csv")
            meta = dict(seed=seed, mode=mode)
            if (case["seed"], case["mode"]) != (seed, mode):
                failures.append((folder.name, "wrong case"))
            logs = []
            for i in range(2):
                calls = events(folder, i)
                before = counters(folder, "before", i)
                after = counters(folder, "after", i)
                delta = {key: after[key] - before[key] for key in before}
                replicas.append(dict(**meta, replica=i, leader=int(i == case["leader"]),
                                     http_invoke=len(calls), **delta))
                logs.extend(calls)
                actual = Counter((c["object_id"], c["request_id"], c["code"]) for c in calls)
                expected = Counter((x["object"], x["id"], x["code"]) for x in traffic if x["replica"] == i)
                if actual != expected:
                    failures.append((folder.name, i, "HTTP and gateway logs differ"))
            for parity, obj in enumerate(("subject", "neighbor")):
                calls = [x for x in traffic if x["object"] == obj]
                ids = {f"id-{lane}-{j}" for lane in range(parity, lanes, 2) for j in range(steps)}
                groups = defaultdict(list)
                for x in calls:
                    groups[x["stage"], x["id"]].append(x)
                receipts = {key: xs[-1]["remaining"] for (stage, key), xs in groups.items()
                            if stage == "spend" and xs[-1]["status"] == 200}
                rows = [x for x in audit if x["object"] == obj]
                audit_ok = sum(x["id"] in receipts and x["status"] == 200 and
                               x["remaining"] == receipts[x["id"]] for x in rows)
                repeats = {key: xs[-1] for (stage, key), xs in groups.items() if stage == "repeat"}
                repeat_ids = {f"id-{lane}-{j}" for lane in range(parity, lanes, 2) for j in range(11, steps, 12)}
                replay_ok = sum(x["status"] == 200 and key in receipts and receipts[key] == x["remaining"]
                                for key, x in repeats.items())
                failed = sum(xs[-1]["status"] != 200 for xs in groups.values())
                before, after = case["before"][obj], case["after"][obj]
                epochs = Counter(e["epoch"] for e in logs if e["object_id"] == obj and e["code"] == "OK")
                ok = (set(receipts) == ids and set(receipts.values()) == set(range(limit-len(ids), limit)) and
                      set(repeats) == repeat_ids and replay_ok == len(repeats) and
                      {x["id"] for x in rows} == ids and len(rows) == audit_ok == len(ids) and failed == 0)
                final = limit - len(ids)
                ok &= case["read_before_audit"][obj] == case["read_after_audit"][obj] == [final, final]
                overlap = spend_overlap = active_spends = None
                if window:
                    intersections = [x for x in calls if x["start_ns"] < window["end_ns"] and
                                     x["end_ns"] > window["start_ns"]]
                    overlap = len(intersections)
                    spends = [x for x in intersections if x["stage"] == "spend"]
                    spend_overlap = len(spends)
                    active_spends = sum(x["start_ns"] < window["start_ns"] for x in spends)
                    ok &= window["status"] == 204 and active_spends > 0
                    ok &= min(x["end_ns"] for x in calls) < window["start_ns"]
                    ok &= max(x["start_ns"] for x in calls) > window["end_ns"]
                if mode == "move" and obj == "subject":
                    ok &= bool(window) and before["worker_id"] != after["worker_id"] == window["target"]
                    ok &= (before["epoch"], after["epoch"]) == (1, 2) and set(epochs) == {1, 2}
                else:
                    ok &= before == after and before["epoch"] == 1 and set(epochs) == {1}
                if not ok:
                    failures.append((folder.name, obj, "ID / balance / owner / overlap check failed"))
                stats.append(dict(**meta, object=obj, unique=len(ids), repeats=len(repeats), http=len(calls),
                                  http_503=sum(x["status"] == 503 for x in calls),
                                  other_errors=sum(x["status"] not in (200, 503) for x in calls),
                                  terminal_errors=failed, repeat_match=replay_ok, audit_match=audit_ok,
                                  remaining0=case["read_before_audit"][obj][0], remaining1=case["read_before_audit"][obj][1],
                                  source=before["worker_id"], target=after["worker_id"], epoch1_ok=epochs[1],
                                  epoch2_ok=epochs[2], overlap=overlap, spend_overlap=spend_overlap,
                                  spends_active_at_move_start=active_spends,
                                  move_ms=round((window["end_ns"]-window["start_ns"])/1e6, 3) if window else None,
                                  **percentiles([x["end_ns"]-x["start_ns"] for x in calls], "http"),
                                  **percentiles([xs[-1]["end_ns"]-xs[0]["start_ns"] for xs in groups.values()], "call")))
    dest.mkdir(parents=True, exist_ok=True)
    save_csv(dest / "cases.csv", stats)
    save_csv(dest / "replicas.csv", replicas)
    if failures:
        raise SystemExit(failures)
    print(f"{len(stats)} object checks and {len(replicas)} replica checks passed")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("raw", type=Path)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    summarize(args.raw, args.out)
