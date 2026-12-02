import argparse
from collections import defaultdict
import json
from pathlib import Path
import re
import statistics


def describe(values):
    return {"min": min(values), "median": statistics.median(values), "max": max(values)}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("raw", type=Path)
    args = parser.parse_args()
    rows = [json.loads(line.removeprefix("LAB-DATA ")) for line in
            (args.raw / "structure.log").read_text().splitlines() if line.startswith("LAB-DATA ")]
    assert len(rows) == 15
    result = {}
    for name in ("hrw", "modulo", "ring128"):
        trials = [r for r in rows if r["Algorithm"] == name]
        assert len(trials) == 5
        total = sum(r["Objects"] for r in trials)
        structure = {}
        for col in ("AddedRemap", "AddedBetweenOld", "RemovedRemap", "RemovedBetweenSurvivors", "ReorderedRemap"):
            fractions = [r[col] / r["Objects"] for r in trials]
            structure[col] = {**describe(fractions), "pooled": sum(r[col] for r in trials) / total}
        pooled = {}
        for col in ("CountsBeforeAdd", "CountsFour", "CountsAfterRemove"):
            counts = {worker: sum(r[col][worker] for r in trials) for worker in trials[0][col]}
            pooled[col] = {"shares": {w: v/total for w, v in counts.items()},
                           "max_to_mean": max(counts.values()) / statistics.mean(counts.values())}
        result[name] = {"objects": total, "remap": structure, "distribution": pooled, "cpu": {}}
    pattern = re.compile(r"BenchmarkAlgorithmComparison/([^/]+)/(\d+)/(\w+)(?:-\d+)?\s+\d+\s+([\d.]+) ns/op\s+(\d+) B/op\s+(\d+) allocs/op")
    bench = defaultdict(list)
    for path in sorted(args.raw.glob("bench-*.log")):
        log = path.read_text()
        assert "\nPASS\n" in log, path
        for name, size, phase, ns, mem, allocs in pattern.findall(log):
            bench[name, size, phase].append((float(ns), int(mem), int(allocs)))
    assert len(bench) == 10
    for (name, size, phase), series in bench.items():
        assert len(series) == 6
        ns, mem, allocs = zip(*series)
        result[name]["cpu"][size + "_" + phase] = {"ns_op": describe(ns), "bytes_op": describe(mem),
                                                  "allocs_op": describe(allocs)}
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
