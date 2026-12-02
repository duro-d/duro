"""Measure one Duro renewal pass with confirmed synthetic leases and Go's virtual clock."""

import argparse
import csv
import json
import os
import platform
import shutil
import subprocess
import tempfile
from pathlib import Path

HERE = Path(__file__).resolve().parent
REV = "baa160191bc2dafde0b1d148db1c86a913eec05a"


def write_matrix(raw):
    results = json.loads((raw / "matrix-nodes.json").read_text())
    if len(results) != 78:
        raise ValueError(f"Expected 78 matrix cells, got {len(results)}")
    fields = ("Assigned", "Listed", "Confirmed", "Submitted", "Renewed", "Expired", "ListRPC", "ConfirmRPC", "RenewRPC")
    with (raw / "matrix.csv").open("w", newline="") as out:
        writer = csv.writer(out, lineterminator="\n")
        writer.writerow(["profile", "workers", "rtt_ms", *fields, "pass_ms", "next_start_ms", "tick_late_ms", "lease_margin_ms"])
        for r in results:
            nodes = r["Nodes"].values()
            totals = [sum(n[f] for n in nodes) for f in fields]
            if totals[0] != r["Assigned"]:
                raise ValueError(r)
            writer.writerow([
                "half_on_w1" if r.get("HotHalf") else "balanced", r["Workers"], r["RTTms"], *totals,
                r["PassMS"], r["NextStartMS"], max(0, r["PassMS"] - 3000), 9000 - r["PassMS"],
            ])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("worktree", type=Path, help="Duro source tree with routing/ and api/ as in baa1601")
    parser.add_argument("--out", type=Path, required=True, help="directory for measured counts and logs")
    args = parser.parse_args()
    repo = args.worktree.resolve()
    module = repo / "routing"
    git = ["git", "-C", str(repo)]
    sources = ["--", "routing", "api"]
    subprocess.run(git + ["diff", "--quiet", REV] + sources, check=True)
    if subprocess.check_output(git + ["ls-files", "--others", "--exclude-standard"] + sources, text=True):
        raise SystemExit("unexpected untracked files in routing/ or api/")
    head = subprocess.check_output(git + ["rev-parse", "HEAD"], text=True).strip()
    with tempfile.TemporaryDirectory() as temp:
        raw = Path(temp)
        overlay = raw / "overlay.json"
        overlay.write_text(json.dumps({"Replace": {
            str(module / "internal/controller/zz_renewal_lab_test.go"): str(HERE / "lab_test.go"),
        }}))
        env = dict(os.environ, RENEWAL_LAB_OUT=str(raw))
        env.setdefault("GOCACHE", str(raw / "gocache"))
        commands = [
            ["go", "test", "-count=1", "-run", "^TestRenewChecks", "./internal/controller"],
            ["go", "test", "-count=1", "-overlay", str(overlay), "-run", "^TestLease(Lab|Matrix)$", "-v", "./internal/controller"],
        ]
        for log, cmd in zip(("baseline.log", "probe.log"), commands):
            run = subprocess.run(cmd, cwd=module, env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
            print(run.stdout, end="", flush=True)
            run.check_returncode()
            (raw / log).write_text(run.stdout)
        write_matrix(raw)
        (raw / "environment.json").write_text(json.dumps({
            "source_revision": REV, "worktree_head": head, "system": platform.platform(),
            "go": subprocess.check_output(["go", "version"], cwd=module, text=True).strip(),
            "python": platform.python_version(), "working_directory": "routing",
            "commands": [[a if a != str(overlay) else "<overlay.json>" for a in c] for c in commands],
            "seed": None, "ordering": "workers w1...wN, sequential object IDs within worker",
            "lease_ttl_ms": 9000, "renewal_tick_ms": 3000, "page_size": 128,
        }, indent=2) + "\n")
        args.out.mkdir(parents=True, exist_ok=True)
        for f in raw.iterdir():
            if f.is_file() and f != overlay:
                shutil.copyfile(f, args.out / f.name)
        print(f"Checked {len(json.loads((raw / 'passes.json').read_text()))} initial and 78 matrix renewal passes.")


if __name__ == "__main__":
    main()
