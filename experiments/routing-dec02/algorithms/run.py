"""Use go test's overlay to run the experiment without changing the checkout."""

import argparse
import json
import os
from pathlib import Path
import platform
import subprocess


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    out = args.out.resolve()
    out.mkdir(parents=True, exist_ok=False)
    source = Path(__file__).with_name("algorithms_test.go").resolve()
    virtual = Path.cwd() / "internal/placement/algorithm_lab_dec02_test.go"
    if virtual.exists():
        raise RuntimeError(f"virtual test name already exists: {virtual}")
    overlay = out / "overlay.json"
    overlay.write_text(json.dumps({"Replace": {str(virtual): str(source)}}) + "\n")
    env = dict(os.environ, GOMAXPROCS="1", GOGC="100")
    metadata = {
        "revision": subprocess.check_output(["git", "rev-parse", "HEAD"], text=True).strip(),
        "go": subprocess.check_output(["go", "version"], text=True).strip(),
        "platform": platform.platform(),
        "architecture": platform.machine(),
        "GOMAXPROCS": 1, "GOGC": 100, "cwd": str(Path.cwd()), "commands": [],
    }

    def run(label, *flags, rotation=0):
        command = ["go", "test", "./internal/placement", "-overlay", str(overlay),
                   "-count=1", "-cpu=1", *flags]
        metadata["commands"].append({"command": command, "DURO_LAB_ROTATION": rotation})
        (out / "config.json").write_text(json.dumps(metadata, indent=2) + "\n")
        with (out / f"{label}.log").open("w") as log:
            subprocess.run(command, env=dict(env, DURO_LAB_ROTATION=str(rotation)),
                           stdout=log, stderr=subprocess.STDOUT, check=True)
        print(label, flush=True)

    run("structure", "-run=^TestAlgorithmComparison$", "-v")
    for rotation in range(6):
        run(f"bench-{rotation+1}", "-run=^$", "-bench=^BenchmarkAlgorithmComparison$",
            "-benchmem", "-benchtime=250ms", rotation=rotation)


if __name__ == "__main__":
    main()
