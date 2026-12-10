"""Run from routing/. The raw logs and CSVs go into a new output directory."""

import argparse
import csv
import json
import os
from pathlib import Path
import re
import statistics
import subprocess


ROOT = Path(__file__).resolve().parent
SIZES = (1, 2, 3, 4, 5, 10, 15, 25, 50, 100)
ALGORITHMS = ("hrw", "modulo", "ring128")


def save(path, rows):
    with path.open("w", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=rows[0], lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)


def collect(directory):
    cells = []
    for line in (directory / "structure.log").read_text().splitlines():
        if not line.startswith("LAB-SCALE "):
            continue
        key_seed, node_seed, n, objs, algo, high, moved, extra = line.split()[1].split(",")
        n, objs, high, moved, extra = map(int, (n, objs, high, moved, extra))
        cells.append(dict(algorithm=algo, nodes=n, objects=objs, key_seed=int(key_seed), node_seed=int(node_seed),
                          maximum_keys=high, remapped=moved, among_old=extra, max_mean=high*n/objs,
                          remap_fraction=moved/objs, equal_share=1/(n+1), remap_over_equal=moved*(n+1)/objs,
                          among_old_fraction=extra/objs))
    assert len(cells) == 450
    save(directory / "trials.csv", cells)
    pattern = re.compile(r"BenchmarkScaleExperiment/([^/]+)/(\d+)(?:-\d+)?\s+\d+\s+([\d.]+) ns/op\s+(\d+) B/op\s+(\d+) allocs/op")
    timings = []
    for repeat in range(1, 7):
        body = (directory / f"timing-{repeat}.log").read_text()
        assert "\nPASS\n" in body
        matches = pattern.findall(body)
        assert len(matches) == len(ALGORITHMS)*len(SIZES)
        for algo, n, ns, mem, allocs in matches:
            timings.append(dict(algorithm=algo, nodes=int(n), repeat=repeat, lookup_ns=float(ns),
                                bytes_per_op=int(mem), allocs_per_op=int(allocs)))
    save(directory / "timings.csv", timings)
    summaries = []
    for algo in ALGORITHMS:
        for n in SIZES:
            runtimes = [x["lookup_ns"] for x in timings if x["nodes"] == n and x["algorithm"] == algo]
            for objs in (1000, 10000, 100000):
                group = [r for r in cells if (r["algorithm"], r["nodes"], r["objects"]) == (algo, n, objs)]
                assert len(group) == 5 and len(runtimes) == 6
                row = dict(algorithm=algo, nodes=n, objects=objs, equal_share=1/(n+1))
                for metric in ("max_mean", "remap_fraction", "among_old_fraction", "remap_over_equal", "lookup_ns"):
                    samples = runtimes if metric == "lookup_ns" else [x[metric] for x in group]
                    row[metric+"_min"] = min(samples)
                    row[metric+"_median"] = statistics.median(samples)
                    row[metric+"_max"] = max(samples)
                summaries.append(row)
    save(directory / "summary.csv", summaries)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", type=Path, required=True)
    options = parser.parse_args()
    directory = options.out.resolve()
    directory.mkdir(parents=True, exist_ok=False)
    overlay = directory / "overlay.json"
    files = [ROOT / "scale_test.go", ROOT.parent / "algorithms/algorithms_test.go"]
    mapping = {str(Path.cwd()/"internal/placement"/("scale_lab_"+p.name)): str(p) for p in files}
    if any(Path(p).exists() for p in mapping):
        raise ValueError("Overlay name is already in use")
    overlay.write_text(json.dumps({"Replace": mapping}, indent=2) + "\n")
    env = dict(os.environ, GOMAXPROCS="1", GOGC="100")
    meta = {"revision": subprocess.check_output(["git", "rev-parse", "HEAD"], text=True).strip(),
            "go": subprocess.check_output(["go", "version"], text=True).strip(),
            "GOMAXPROCS": 1, "GOGC": 100, "commands": []}

    def run(label, flags, rotation=0):
        cmd = ["go", "test", "./internal/placement", "-overlay", str(overlay), "-count=1", "-cpu=1", *flags]
        meta["commands"].append({"command": cmd, "DURO_LAB_ROTATION": rotation})
        (directory/"config.json").write_text(json.dumps(meta, indent=2) + "\n")
        with (directory/f"{label}.log").open("w") as log:
            subprocess.run(cmd, check=True, stdout=log, stderr=subprocess.STDOUT,
                           env=dict(env, DURO_LAB_ROTATION=str(rotation)))
        print(label, flush=True)

    run("structure", ["-run=^TestScaleExperiment$", "-v"])
    for repeat in range(1, 7):
        run(f"timing-{repeat}", ["-run=^$", "-bench=^BenchmarkScaleExperiment$", "-benchtime=150ms",
                                 "-benchmem"], repeat-1)
    collect(directory)


if __name__ == "__main__":
    main()
