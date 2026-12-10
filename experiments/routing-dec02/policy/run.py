"""Run a placement-package experiment in a clean Duro worktree using a Go overlay."""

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


def read_rows(raw, name):
    with gzip.open(raw / name, "rt", newline="", encoding="utf-8") as file:
        yield from csv.DictReader(file)


def require(condition, detail):
    if not condition:
        raise ValueError(detail)


def summarize(raw):
    counts, fallback = defaultdict(Counter), Counter()
    churn, joins, traffic = Counter(), 0, defaultdict(Counter)
    ids = set()
    for i, row in enumerate(read_rows(raw, "inventory.csv.gz")):
        obj = row.pop("object")
        require(obj not in ids, obj)
        ids.add(obj)
        join = row.pop("join_w4")
        for key, cell in row.items():
            owner = cell.removesuffix("*")
            require(owner in {"w1", "w2", "w3", "w4"}, (key, owner))
            counts[key][owner] += 1
            if cell.endswith("*"):
                fallback[key] += 1
            require(cell.endswith("*") == (key == "load_stale"), (obj, key, cell))
        for n in (1, 2, 3, 4):
            require(row[f"load{n}"] == row[f"hrw{n}"], (obj, n))
        for n in (1, 2, 3):
            old, new = row[f"hrw{n}"], row[f"hrw{n + 1}"]
            if new != old:
                require(new == f"w{n + 1}", (obj, old, new))
                churn[f"{n}_to_{n + 1}"] += 1
        require(join == ("w4" if row["hrw3"] != row["hrw4"] else ""), (obj, join))
        joins += bool(join)
        for key in ("hrw_grad", "hrw_only_w4", "hrw_stale"):
            require(row[key] == row["hrw4"], (obj, key))
        require(row["load_grad"] == "w1", obj)
        require(row["load_only_w4"] == "w4", obj)
        require(row["load_stale"] == row["hrw4"] + "*", obj)
        if i < 10_000:
            owner = row["hrw4"]
            traffic["uniform"][owner] += 1
            traffic["single_hot"][owner] += 39_996 if i == 0 else 1
            traffic["first_hot"][owner] += 16 if i < 2_000 else 1
            traffic["second_hot"][owner] += 16 if 2_000 <= i < 4_000 else 1
    require(len(ids) == 100_000, len(ids))

    accepted, probes = Counter(), Counter()
    for row in read_rows(raw, "plans.csv.gz"):
        label = row["case"]
        gap, share = float(row["base_gap"]), float(row["object_busy"])
        expect_move = (
            label in {"steady", "cooldown_60s"}
            and gap > 0.25
            and abs(gap - share) < gap
        )
        require(row["move"] == str(expect_move).lower(), row)
        require(row["target"] == ("w2" if expect_move else ""), row)
        accepted[label] += expect_move
        probes[label] += 1
    require(len(probes) == 6 and all(n == 32 for n in probes.values()), probes)
    return {
        "seed_pcg": [20261202, 19],
        "unique_ids": len(ids),
        "first_placement_counts": counts,
        "fallback_counts_nonzero": fallback,
        "changed_hrw_targets": churn,
        "plan_join_proposed_w4": joins,
        "traffic_weights_at_fixed_equal_snapshot_4_workers": traffic,
        "load_move_probes": probes,
        "load_move_proposals": accepted,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("worktree", type=Path)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    repo = args.worktree.resolve()
    module = repo / "routing"
    git = ["git", "-C", str(repo)]
    rev = subprocess.check_output(git + ["rev-parse", "HEAD"], text=True).strip()
    require(rev == REV, f"expected {REV}, got {rev}")
    status = subprocess.check_output(
        git
        + [
            "status",
            "--porcelain",
            "--untracked-files=all",
            "--",
            "routing/internal/placement",
            "routing/go.mod",
            "routing/go.sum",
        ],
        text=True,
    )
    require(not status, status)

    raw = args.out.resolve()
    raw.mkdir(parents=True, exist_ok=False)
    with tempfile.TemporaryDirectory() as temp:
        overlay = Path(temp) / "overlay.json"
        overlay.write_text(
            json.dumps(
                {
                    "Replace": {
                        str(module / "internal/placement/zz_policy_lab_test.go"): str(
                            HERE / "lab_test.go"
                        ),
                    }
                }
            )
        )
        env = dict(os.environ, PLACEMENT_OUTPUT=str(raw))
        commands = [
            ["go", "test", "-count=1", "./internal/placement"],
            [
                "go",
                "test",
                "-overlay",
                str(overlay),
                "-count=1",
                "-run",
                "^TestLab",
                "-v",
                "./internal/placement",
            ],
        ]
        for log, command in zip(("baseline.log", "probe.log"), commands):
            run = subprocess.run(
                command,
                check=False,
                cwd=module,
                env=env,
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
                text=True,
            )
            print(run.stdout, end="")
            (raw / log).write_text(run.stdout)
            run.check_returncode()
        summary = summarize(raw)
        (raw / "summary.json").write_text(
            json.dumps(summary, indent=2, sort_keys=True) + "\n"
        )
        meta = {
            "duro_revision": rev,
            "go": subprocess.check_output(
                ["go", "version"], cwd=module, text=True
            ).strip(),
            "python": platform.python_version(),
            "system": platform.platform(),
            "commands_cwd": "routing",
            "commands": [
                [a if a != str(overlay) else "<overlay.json>" for a in c]
                for c in commands
            ],
            "simulated_now": "2026-12-02T00:00:00Z",
        }
        (raw / "environment.json").write_text(json.dumps(meta, indent=2) + "\n")
        print(
            f"Checked {summary['unique_ids']} IDs and {sum(summary['load_move_probes'].values())} planner scenarios."
        )


if __name__ == "__main__":
    main()
