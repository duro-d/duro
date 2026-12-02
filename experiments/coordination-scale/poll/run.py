#!/usr/bin/env python3
"""Run the controller overlay, check wave timing and write per-phase counts."""
import argparse
import csv
import hashlib
import json
import math
import platform
import struct
import subprocess
import tempfile
from pathlib import Path

HERE = Path(__file__).resolve().parent
REPO = HERE.parents[2]
ROUTING = REPO / "routing"


def check(ok, r, detail):
    if not ok:
        raise ValueError(f"{r['Clock']}/{r['Profile']}/{r['Phase']} ({r['Nodes']}, {r['BaseMS']}): {detail}")


def hrw(object_id, ids):
    def weight(worker):
        key = b"".join(struct.pack(">I", len(s)) + s for s in (object_id.encode(), worker.encode()))
        return hashlib.sha256(key).digest()
    return max(ids, key=weight)


def sweep_ms(r):
    # Independent scheduling model: each next ID is dispatched to the first free slot.
    slots = [0] * r["Limit"]
    for i in range(r["Nodes"]):
        slot = slots.index(min(slots))
        service = 1000 if r["Profile"] == "mixed" and i in (2, 12, 30) else r["BaseMS"]
        slots[slot] += service
    return max(slots)


def inspect(r):
    profile, phase, n = r["Profile"], r["Phase"], r["Nodes"]
    ops, calls = r["Ops"], r["RPCs"] or []
    durations = sorted(op["EndUS"] - op["StartUS"] for op in ops)
    ok = [op for op in ops if op["Status"] == "OK"]
    timeouts = sum(op["Status"] == "DeadlineExceeded" for op in ops)
    no_workers = sum(op["Status"] == "Unavailable" for op in ops)
    rpc_timeouts = sum(c["Status"] == "DeadlineExceeded" for c in calls)
    check(r["Lookups"] == len(ops) and r["Reserves"] == len(ok), r, "lookup/reservation count")
    check(r["Peak"] <= min(n, r["Limit"]), r, "concurrent RPC limit")
    check(all(op["Target"] for op in ok), r, "missing owner")
    check(len(ok) + timeouts + no_workers == len(ops), r, "unexpected caller error")
    expected = None
    if r["Clock"] == "model":
        # Complete homogeneous sweeps use ceil(N/8) waves. Mixed durations use list scheduling.
        single = sweep_ms(r)
        if profile != "mixed":
            check(single == math.ceil(n / r["Limit"]) * r["BaseMS"], r, "wave model")
        sweeps = 1
        if phase in ("warm", "hot", "age949"):
            sweeps = 0
        if profile in ("repeated-sweeps", "paired-capacity") and single >= 950:
            sweeps = len(ops)
        expected = single * sweeps
        polls = n * sweeps
        expired, unavailable = 0, 0
        if profile == "caller-deadline" and phase == "aborted":
            expected, polls, expired = 75, 16, 1
        elif profile == "waiter-deadline":
            expired = 1
        elif profile == "create-budget":
            expected, polls, expired = 8000, 72, 1
        elif profile == "no-eligible":
            unavailable = 1
        check(r["ElapsedUS"] == expected * 1000, r, f"wave model {expected} ms")
        check(len(calls) == polls, r, f"expected {polls} polls")
        check(timeouts == expired and no_workers == unavailable, r, "caller outcomes")
        check(r["Directory"] == len(ops) - int(profile == "waiter-deadline"), r, "gate behavior")
        check(r["Fallbacks"] == (len(ok) if profile == "aged" else 0), r, "fallback count")
        expected_rpc_timeouts = 3 if profile == "mixed" else (8 if phase in ("aborted", "internal") else 0)
        check(rpc_timeouts == expected_rpc_timeouts, r, "worker poll timeouts")
        # Expected eligible set and sample ages at completion are independent of the controller snapshot.
        eligible = {"mixed": 27, "no-eligible": 0}.get(profile, n)
        fresh = {"aged": 0, "mixed": 25, "aging-in-flight": 48}.get(profile, eligible)
        if phase in ("aborted", "internal"):
            eligible, fresh = 0, 0
        check((eligible, fresh) == (r["Eligible"], r["FreshEligible"]), r, "eligible/fresh workers")
        ids = [f"w{i:03d}" for i in range(n)]
        if profile == "mixed":
            ids = ["w019"]
        elif profile == "aging-in-flight":
            ids = ids[16:]
        for op in ok:
            check(op["Target"] == hrw(op["Object"], ids), r, "load/HRW target")
        if profile == "paired-capacity":
            check(r["Peak"] == r["Limit"], r, "paired RPC peak")
            if single < 950:
                check(durations == [single * 1000] * len(ops), r, "single shared sweep")
        if profile in ("repeated-sweeps", "paired-capacity") and single >= 950:
            check(durations == [single * i * 1000 for i in range(1, 5)], r, "serial sweeps")
        if profile == "waiter-deadline":
            check(durations == [75_000, 200_000, 200_000], r, "gate waiter deadline")
    else:
        check(len(ok) == len(ops) and rpc_timeouts == 0, r, "wall-clock reservations")
        check(r["Directory"] == len(ops), r, "membership read on warm path")
        if phase == "cold" or r["BaseMS"] == 80:
            check(len(calls) == n, r, "wall-clock full sweep")
        else:
            check(len(calls) in (0, n), r, "wall-clock cache decision")
    return dict(clock=r["Clock"], profile=profile, phase=phase, limit=r["Limit"], workers=n, rpc_ms=r["BaseMS"],
                trial=r["Repeat"], requests=len(ops), ok=len(ok), deadline=timeouts, unavailable=no_workers,
                directory=r["Directory"], polls=len(calls), poll_deadline=rpc_timeouts, peak=r["Peak"],
                eligible=r["Eligible"], fresh_eligible=r["FreshEligible"], fallbacks=r["Fallbacks"],
                lookup=r["Lookups"], reserve=r["Reserves"], first_ms=durations[0] / 1000,
                last_ms=durations[-1] / 1000, elapsed_ms=r["ElapsedUS"] / 1000,
                expected_model_ms=expected)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("out", type=Path, help="directory for trace, metadata, summary and Go log")
    parser.add_argument("--race", action="store_true")
    args = parser.parse_args()
    out = args.out.resolve()
    out.mkdir(parents=True, exist_ok=True)
    if any(out.iterdir()):
        parser.error(f"output directory must be empty: {out}")
    records = []
    with tempfile.TemporaryDirectory() as tmp:
        overlay = Path(tmp, "overlay.json")
        mapping = {str(ROUTING / "internal/controller/scale_experiment_test.go"): str(HERE / "poll_test.go.txt")}
        for limit in (8, 16):
            if limit == 16:
                policy = ROUTING / "internal/controller/policy.go"
                source = policy.read_text()
                if source.count("parallel(ctx, indexes, 8,") != 1:
                    raise ValueError("poll concurrency site changed")
                variant = Path(tmp, "policy.go")
                variant.write_text(source.replace("parallel(ctx, indexes, 8,", "parallel(ctx, indexes, 16,"))
                mapping[str(policy)] = str(variant)
            overlay.write_text(json.dumps({"Replace": mapping}))
            pattern = "^TestPollScale(Capacity)?$" if limit == 8 else "^TestPollScaleCapacity$"
            cmd = ["go", "test", "-count=1", "-v", "-run", pattern, "-overlay", str(overlay)]
            if args.race:
                cmd.append("-race")
            cmd.append("./internal/controller")
            log = out / f"go-test-limit-{limit}.log"
            with log.open("x") as f:
                p = subprocess.run(cmd, cwd=ROUTING, stdout=f, stderr=subprocess.STDOUT)
            if p.returncode:
                raise SystemExit(log.read_text()[-4000:])
            for line in log.read_text().splitlines():
                if "POLL_DATA " in line:
                    records.append(dict(json.loads(line.split("POLL_DATA ", 1)[1]), Limit=limit))
    if len(records) != 110:
        raise ValueError(f"expected 110 phases, got {len(records)}")
    with (out / "trace.jsonl").open("w") as f:
        for record in records:
            print(json.dumps(record, separators=(",", ":")), file=f)
    rows = [inspect(record) for record in records]
    with (out / "summary.csv").open("w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=rows[0], lineterminator="\n")
        w.writeheader()
        w.writerows(rows)
    metadata = dict(source_commit=subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=REPO, text=True).strip(),
                    toolchain=subprocess.check_output(["go", "version"], text=True).strip(), host=platform.platform(),
                    race=args.race, configuration="load; in-process clients; no network; synthetic active controller term 1",
                    seed="fixed worker IDs, object IDs, delays and order; no workload PRNG; opaque reservation tokens random",
                    phases=len(records))
    (out / "metadata.json").write_text(json.dumps(metadata, indent=2) + "\n")
    print(f"{len(rows)} phases verified; {out}")


if __name__ == "__main__":
    main()
