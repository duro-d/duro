#!/usr/bin/env python3
"""Check warm and cold HTTP requests while every default lookup slot is held."""
import argparse
import csv
import hashlib
import json
import os
import platform
import subprocess
import tempfile
from pathlib import Path


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    output = args.output.resolve()
    output.mkdir(parents=True, exist_ok=True)
    if any(output.iterdir()):
        parser.error("use an empty output directory")
    here = Path(__file__).resolve().parent
    routing = here.parents[2] / "routing"
    env = dict(os.environ, GOMAXPROCS="4")
    with tempfile.TemporaryDirectory() as name:
        tmp = Path(name)
        binary = tmp / "slots.test"
        overlay = tmp / "overlay.json"
        files = [here / "cold_test.go", here / "slots_test.go"]
        overlay.write_text(json.dumps({"Replace": {str(routing / "internal/gateway" / p.name): str(p) for p in files}}))
        subprocess.run(["go", "test", "-race", "-c", "-overlay", str(overlay), "-o", str(binary),
                        "./internal/gateway"], cwd=routing, env=env, check=True)
        meta = {"revision": subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=routing, text=True).strip(),
                "go": subprocess.check_output(["go", "version"], cwd=routing, text=True).strip(),
                "python": platform.python_version(), "arch": platform.machine(), "GOMAXPROCS": 4,
                "race": True, "series": 3,
                "input_sha256": {p.name: hashlib.sha256(p.read_bytes()).hexdigest() for p in [*files, Path(__file__)]}}
        (output / "environment.json").write_text(json.dumps(meta, indent=2)+"\n")
        rows = []
        for i in range(1, 4):
            path = output / f"series-{i}.json"
            env["SLOTS_OUTPUT"] = str(path)
            subprocess.run([str(binary), "-test.run=^TestOccupiedLookupSlots$", "-test.timeout=30s"],
                           cwd=routing, env=env, check=True)
            rows.append({"series": i, **json.loads(path.read_text())})
    with (output / "slots.csv").open("w", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=rows[0].keys(), lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)


if __name__ == "__main__":
    main()
