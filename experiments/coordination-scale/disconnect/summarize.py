"""Publish measured client intervals, election evidence and counts by controller phase."""

import argparse
import csv
import gzip
import json
from collections import Counter
from pathlib import Path


def csv_rows(path, rows):
    with path.open("w", newline="") as out:
        writer = csv.DictWriter(out, fieldnames=rows[0], lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)


def main(source, out):
    out.mkdir(parents=True, exist_ok=False)
    windows, times, evidence = [], [], []
    for trial in sorted(source.glob("*/summary.json")):
        result = json.loads(trial.read_text())
        name = trial.parent.name
        events = [json.loads(line) for line in (trial.parent / "events.jsonl").read_text().splitlines()]
        old = result["initial_router"]
        peer = 1 - old
        fault = result["fault"]
        start = next(e["t"] for e in events if e["kind"] in ("control-start", "cut"))
        reconnect = next(e["t"] for e in events if e["kind"] in ("control-end", "reconnect"))
        measured = [
            e
            for e in events
            if e["kind"] == "api" and e["phase"] in ("stable", "during", "after", "rejoined")
        ]
        counts = Counter()
        new_lower = new_upper = 0
        if fault:
            samples = [e["samples"][peer] for e in events if e["kind"] == "roles" and e["t"] >= start]
            first = next(i for i, s in enumerate(samples) if s["gauge"] == 1 and s["register_ok"] >= 1)
            assert first > 0 and samples[first - 1]["gauge"] == 0
            new_lower, new_upper = samples[first - 1]["start"], samples[first]["end"]
            old_create = [
                e for e in measured if e["router"] == old and e["op"] == "create" and e["status"] == 200
            ]
            first_old = next(e["t"] for e in old_create if e["start"] >= reconnect)
            first_peer = next(
                e["t"]
                for e in measured
                if e["router"] == peer
                and e["op"] == "create"
                and e["status"] == 200
                and e["start"] >= new_upper
            )
            rejoin = next(
                e["t"]
                for e in events
                if e["kind"] == "candidates" and e["when"] == "rejoin" and len(e["members"]) == 2
            )
            times.append(
                {
                    "run": name,
                    "old": old,
                    "term_old": result["initial_term"],
                    "term_new": result["new_term"],
                    "last_peer_zero_start_s": round(new_lower - start, 3),
                    "first_peer_leader_end_s": round(new_upper - start, 3),
                    "first_peer_create_after_election_s": round(first_peer - start, 3),
                    "last_old_create_before_reconnect_s": round(
                        max(e["t"] for e in old_create if e["t"] < reconnect) - start, 3
                    ),
                    "link_down_s": round(reconnect - start, 3),
                    "old_create_after_reconnect_s": round(first_old - reconnect, 3),
                    "old_candidacy_seen_after_reconnect_s": round(rejoin - reconnect, 3),
                }
            )
        for e in measured:
            phase = e["phase"]
            if phase == "during" and fault:
                if e["t"] <= new_lower:
                    phase = "before-new-controller"
                elif e["start"] >= new_upper:
                    phase = "new-controller"
                else:
                    phase = "election-boundary"
            role = "initial" if e["router"] == old else "peer"
            counts[phase, role, e["op"], e["status"]] += 1
        windows.extend(
            {"run": name, "window": k[0], "router": k[1], "op": k[2], "http": k[3], "n": v}
            for k, v in sorted(counts.items())
        )
        for event in events:
            if event["kind"] in (
                "api",
                "roles",
                "candidates",
                "old-term-probe",
                "cut",
                "reconnect",
                "control-start",
                "control-end",
                "etcd",
                "owner",
            ):
                evidence.append(dict(run=name, **event))
        for i in range(2):
            rows = (trial.parent / f"router{i}.log").read_text().splitlines()
            for row in rows:
                if row.startswith("{") and (e := json.loads(row)).get("msg") == "controller elected":
                    evidence.append(
                        {
                            "run": name,
                            "kind": "elected-log",
                            "router": i,
                            "term": e["term"],
                            "time": e["time"],
                        }
                    )
        evidence.append(
            {
                "run": name,
                "kind": "checks",
                "reconciled_creates": result["reconciled_creates"],
                "objects": result["objects"],
            }
        )
    assert times and windows
    csv_rows(out / "availability.csv", windows)
    csv_rows(out / "times.csv", times)
    raw = "".join(json.dumps(e, separators=(",", ":")) + "\n" for e in evidence).encode()
    (out / "observations.jsonl.gz").write_bytes(gzip.compress(raw, mtime=0))
    environment = json.loads((source / "environment.json").read_text())
    environment["argv"] = ["--lease-seconds", str(environment["assignment_ttl_s"]), "--out", "OUTPUT"]
    (out / "environment.json").write_text(json.dumps(environment, indent=2) + "\n")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", type=Path)
    parser.add_argument("out", type=Path)
    args = parser.parse_args()
    main(args.source, args.out)
