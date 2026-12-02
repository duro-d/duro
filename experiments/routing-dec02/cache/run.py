"""Run the Duro gateway resolver traces without changing the source checkout."""

import argparse
import csv
import gzip
import json
import os
import platform
import subprocess
import tempfile
from collections import Counter, defaultdict
from pathlib import Path

HERE = Path(__file__).resolve().parent
REV = "baa160191bc2dafde0b1d148db1c86a913eec05a"


def check_traces(raw):
    observed = defaultdict(Counter)
    identities = defaultdict(dict)
    with gzip.open(raw / "traces.csv.gz", "rt", newline="") as stream:
        for row in csv.DictReader(stream):
            trace, variant = row["trace"], row["variant"]
            step = int(row["logical_ms"])
            ident = row["object"], row["worker"]
            if ident != identities[trace].setdefault(step, ident):
                raise ValueError(f"{variant} diverged at {trace}/{step}")
            c = observed[trace, variant]
            c["steps"] += 1
            for field in ("source_calls", "hrw_select", "hit", "miss"):
                c[field] += int(row[field])
    summary = json.loads((raw / "traces.json").read_text())
    if len(observed) != 12 or len(summary) != 12:
        raise ValueError("incomplete set of traces")
    for result in summary:
        trace, variant = result["Trace"], result["Resolver"]
        c = observed[trace, variant]
        stats = result["Cache"] or {"Hits": 0, "Misses": 0}
        if (
            len(identities[trace]),
            c["steps"],
            c["source_calls"],
            c["hrw_select"],
            c["hit"],
            c["miss"],
        ) != (
            12000,
            result["Steps"],
            result["SourceCalls"],
            result["HRWSelections"],
            stats["Hits"],
            stats["Misses"],
        ):
            raise ValueError(f"raw counters differ at {trace}/{variant}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("worktree", type=Path)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    repo = args.worktree.resolve()
    module = repo / "routing"
    git = ["git", "-C", str(repo)]
    rev = subprocess.check_output(git + ["rev-parse", "HEAD"], text=True).strip()
    if rev != REV or subprocess.check_output(
        git
        + ["status", "--porcelain", "--untracked-files=all", "--", "routing", "api"],
        text=True,
    ):
        raise SystemExit(f"expected a clean checkout of {REV}")
    raw = args.out.resolve()
    raw.mkdir(parents=True, exist_ok=False)
    with tempfile.TemporaryDirectory() as temp:
        overlay = Path(temp) / "overlay.json"
        overlay.write_text(
            json.dumps(
                {
                    "Replace": {
                        str(module / "internal/gateway/zz_cache_lab_test.go"): str(
                            HERE / "lab_test.go"
                        ),
                    }
                }
            )
        )
        env = dict(os.environ, CACHE_LAB_OUT=str(raw))
        commands = [
            [
                "go",
                "test",
                "-count=1",
                "-run",
                "TestRouteCache|TestLateStale|TestLookupCoal",
                "./internal/gateway",
            ],
            [
                "go",
                "test",
                "-count=1",
                "-overlay",
                str(overlay),
                "-run",
                "^TestCacheLab",
                "-v",
                "./internal/gateway",
            ],
        ]
        for log, cmd in zip(("baseline.log", "probe.log"), commands):
            run = subprocess.run(
                cmd,
                check=False,
                cwd=module,
                env=env,
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
                text=True,
            )
            print(run.stdout, end="", flush=True)
            (raw / log).write_text(run.stdout)
            run.check_returncode()
        check_traces(raw)
        (raw / "environment.json").write_text(
            json.dumps(
                {
                    "duro_revision": rev,
                    "system": platform.platform(),
                    "go": subprocess.check_output(
                        ["go", "version"], cwd=module, text=True
                    ).strip(),
                    "python": platform.python_version(),
                    "working_directory": "routing",
                    "commands": [
                        [a if a != str(overlay) else "<overlay.json>" for a in c]
                        for c in commands
                    ],
                    "seed_pcg": [20261202, 26],
                    "logical_step_ms": 1,
                    "objects": 4096,
                    "cache_entries": 128,
                    "cache_bytes": 64 << 20,
                    "ttl_ms": [30000, 250],
                },
                indent=2,
            )
            + "\n"
        )
        print("Checked 3 traces by 4 strategies, 12000 resolutions per cell.")


if __name__ == "__main__":
    main()
