"""Replay the archived skew sequence through Duro's gateway resolver."""

import argparse
import csv
import gzip
import hashlib
import json
import os
import subprocess
import tempfile
from pathlib import Path

HERE = Path(__file__).resolve().parent
REV = "baa160191bc2dafde0b1d148db1c86a913eec05a"
SKEW_SHA256 = "9e2bf261d710f69628ea2758bc52cb9670759f848a71c5dacfbf2d62bb78aef0"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("worktree", type=Path)
    parser.add_argument("--trace", type=Path, required=True, help="traces.csv.gz from cache/run.py")
    parser.add_argument("--out", type=Path, required=True, help="new CSV file")
    args = parser.parse_args()
    repo = args.worktree.resolve()
    git = ["git", "-C", str(repo)]
    rev = subprocess.check_output(git + ["rev-parse", "HEAD"], text=True).strip()
    if rev != REV or subprocess.check_output(
        git + ["status", "--porcelain", "--untracked-files=all", "--", "routing", "api"]
    ):
        raise SystemExit(f"expected unmodified routing and api at {REV}")

    module = repo / "routing"
    with tempfile.TemporaryDirectory() as temp:
        work = Path(temp)
        replay = work / "trace.tsv"
        with gzip.open(args.trace, "rt", encoding="ascii", newline="") as src:
            ordered_rows = (
                (row["logical_ms"], row["object"], row["worker"])
                for row in csv.DictReader(src)
                if (row["trace"], row["variant"]) == ("skew", "directory")
            )
            # Compare the selected sequence independently of the gzip encoding.
            replay.write_bytes("".join("\t".join(row) + "\n" for row in ordered_rows).encode("ascii"))
        if hashlib.sha256(replay.read_bytes()).hexdigest() != SKEW_SHA256:
            raise SystemExit("skew/directory sequence differs from the archived trace")

        overlay = work / "overlay.json"
        overlay.write_text(json.dumps({"Replace": {
            str(module / "internal/gateway/zz_cache_capacity_test.go"): str(HERE / "capacity_test.go")
        }}))
        result = work / "results.csv"
        env = dict(os.environ, DURO_TRACE=str(replay), DURO_RESULT=str(result))
        subprocess.run(
            ["go", "test", "-count=1", "-overlay", str(overlay), "-run",
             "^TestCapacityOnSkewTrace$", "./internal/gateway"],
            cwd=module,
            env=env,
            check=True,
        )
        with args.out.open("xb") as dst:
            dst.write(result.read_bytes())


if __name__ == "__main__":
    main()
