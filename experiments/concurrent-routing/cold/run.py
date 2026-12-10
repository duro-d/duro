#!/usr/bin/env python3
"""Run the HTTP/gRPC experiment and summarize successful and rejected requests."""
import argparse
import csv
import hashlib
import json
import math
import os
import platform
import subprocess
import sys
import tempfile
from collections import defaultdict
from pathlib import Path

HERE = Path(__file__).resolve().parent
ROUTING = HERE.parents[2] / "routing"


def distribution(values):
    if not values:
        return ["", ""]
    values = sorted(values)
    return [round(values[math.ceil(q * len(values)) - 1] / 1e6, 3) for q in (0.50, 0.95)]


def summarize(output):
    groups = defaultdict(list)
    for path in sorted(output.glob("series-*.jsonl")):
        for line in path.read_text().splitlines():
            sample = json.loads(line)
            key = (sample["Gateways"], sample["Objects"], sample["DelayMS"], sample["Size"], sample["MaxLookups"], 256, "warm" if sample["Warm"] else "cold")
            groups[key].append(sample)

    with (output / "summary.csv").open("w", newline="") as stream:
        writer = csv.writer(stream, lineterminator="\n")
        writer.writerow("gateways objects delay_ms burst_size max_lookups max_requests cache series requests ok overloaded calls_min calls_max hits_total misses_total peak_per_gateway ok_p50_ms ok_p95_ms overloaded_p50_ms overloaded_p95_ms release_to_start_p95_ms conn_wait_p95_ms".split())
        for key, samples in sorted(groups.items()):
            responses = [r for s in samples for r in s["Responses"]]
            ok = [r["DurationNS"] for r in responses if r["Code"] == "OK"]
            reject = [r["DurationNS"] for r in responses if r["Code"] == "OVERLOADED"]
            assert len(ok) + len(reject) == len(responses)
            calls = [sum(s["Calls"].values()) for s in samples]
            peak = max(max(s["Peak"].values(), default=0) for s in samples)
            writer.writerow([*key, len(samples), len(responses), len(ok), len(reject), min(calls), max(calls),
                             sum(s["Hits"] for s in samples), sum(s["Misses"] for s in samples), peak,
                             *distribution(ok), *distribution(reject),
                             distribution([r["StartNS"] for r in responses])[1],
                             distribution([r["ConnWaitNS"] for r in responses])[1]])


def run():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path, help="empty or new output directory")
    parser.add_argument("--series", type=int, default=5)
    parser.add_argument("--seed", type=int, default=20261202)
    parser.add_argument("--race", action="store_true", help="check the harness with Go's race detector")
    args = parser.parse_args()
    output = args.output.resolve()
    output.mkdir(parents=True, exist_ok=True)
    if args.series < 1 or any(output.iterdir()):
        parser.error("use a positive series count and an empty output directory")
    env = dict(os.environ, GOMAXPROCS="4")
    with tempfile.TemporaryDirectory() as name:
        tmp = Path(name)
        binary = tmp / "cold.test"
        overlay = tmp / "overlay.json"
        original = ROUTING / "internal/gateway/cold_experiment_test.go"
        overlay.write_text(json.dumps({"Replace": {str(original): str(HERE / "cold_test.go")}}))
        build = ["go", "test", "-c", "-overlay", str(overlay), "-o", str(binary)]
        if args.race:
            build.append("-race")
        subprocess.run(build + ["./internal/gateway"], cwd=ROUTING, env=env, check=True)
        meta = {"revision": subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROUTING, text=True).strip(),
                "go": subprocess.check_output(["go", "version"], cwd=ROUTING, env=env, text=True).strip(),
                "grpc": subprocess.check_output(["go", "list", "-m", "google.golang.org/grpc"], cwd=ROUTING, env=env, text=True).strip(),
                "os": platform.system(), "kernel": platform.release(), "arch": platform.machine(),
                "python": platform.python_version(), "cpus": os.cpu_count(), "GOMAXPROCS": 4,
                "input_sha256": {p.name: hashlib.sha256(p.read_bytes()).hexdigest() for p in (HERE/"cold_test.go", HERE/"run.py")},
                "first_seed": args.seed, "series": args.series, "race": args.race, "argv":sys.argv}
        (output / "environment.json").write_text(json.dumps(meta, indent=2)+"\n")
        for index in range(args.series):
            env.update(COLD_OUTPUT=str(output / f"series-{index + 1}.jsonl"), COLD_SEED=str(args.seed + index))
            subprocess.run([str(binary), "-test.run=^TestColdLookupExperiment$", "-test.timeout=3m"], cwd=ROUTING, env=env, check=True)
    summarize(output)


if __name__ == "__main__":
    run()
