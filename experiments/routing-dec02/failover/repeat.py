"""Run paired HRW and load failover experiments against a Duro checkout."""

import argparse
import importlib.util
import json
import os
import platform
import signal
import subprocess
import sys
import time
from pathlib import Path


def observe(policy, seed, directory):
    source = Path.cwd() / "e2e" / "run.py"
    spec = importlib.util.spec_from_file_location("duro_e2e", source)
    e2e = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(e2e)
    clock = {}

    def on_audit(event, args):
        if event == "os.kill" and args[1] == signal.SIGKILL:
            clock.setdefault("kill_ns", time.monotonic_ns())

    original_request = e2e.request
    leader_sample = f'duro_routing_is_controller{{policy="{policy}"}} 1'

    def timed_request(url, *args, **kwargs):
        status, body = original_request(url, *args, **kwargs)
        if (
            "kill_ns" in clock
            and url.endswith("/metrics")
            and status == 200
            and leader_sample in body.splitlines()
        ):
            clock.setdefault("observed_controller_ns", time.monotonic_ns())
        return status, body

    sys.addaudithook(on_audit)
    e2e.request = timed_request
    sys.argv = [
        str(source),
        "--policy",
        policy,
        "--seed",
        str(seed),
        "--artifacts",
        str(directory),
    ]
    try:
        e2e.main()
    finally:
        (directory / "election-clock.json").write_text(
            json.dumps(clock, indent=2) + "\n"
        )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("worktree", type=Path)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--seeds", type=int, nargs="+", required=True)
    parser.add_argument("--one", choices=["hrw", "load"], help=argparse.SUPPRESS)
    args = parser.parse_args()
    args.out = args.out.resolve()
    repo = args.worktree.resolve()
    os.chdir(repo / "routing")
    if args.one:
        observe(args.one, args.seeds[0], args.out)
        return
    raw = args.out
    rev = subprocess.check_output(["git", "rev-parse", "HEAD"], text=True).strip()
    status = subprocess.check_output(
        ["git", "-C", str(repo), "status", "--porcelain", "--", "api", "routing"],
        text=True,
    )
    if rev != "baa160191bc2dafde0b1d148db1c86a913eec05a" or status:
        raise SystemExit("expected clean api and routing at baa1601")
    raw.mkdir(parents=True, exist_ok=False)
    script = Path(__file__).resolve()
    with (raw / "baseline.log").open("w") as log:
        subprocess.run(
            ["go", "test", "-count=1", "./internal/controller"],
            stdout=log,
            stderr=subprocess.STDOUT,
            check=True,
        )
    host = {
        "platform": platform.platform(),
        "architecture": platform.machine(),
        "cpus": os.cpu_count(),
        "python": sys.version,
        "duro_revision": rev,
        "seeds": args.seeds,
    }
    (raw / "config.json").write_text(json.dumps(host, indent=2) + "\n")
    failures = 0
    for i, seed in enumerate(args.seeds):
        for policy in ("hrw", "load") if i % 2 == 0 else ("load", "hrw"):
            directory = raw / f"{policy}-{seed}"
            directory.mkdir()
            cmd = [
                sys.executable,
                "-B",
                str(script),
                str(repo),
                "--out",
                str(directory),
                "--seeds",
                str(seed),
                "--one",
                policy,
            ]
            started = time.time()
            with (
                (directory / "stdout.log").open("w") as out,
                (directory / "stderr.log").open("w") as err,
            ):
                proc = subprocess.run(cmd, stdout=out, stderr=err, check=False)
            result = {
                "policy": policy,
                "seed": seed,
                "start_unix": started,
                "end_unix": time.time(),
                "exit": proc.returncode,
            }
            (directory / "exit.json").write_text(json.dumps(result, indent=2) + "\n")
            print(f"{policy}-{seed} exit={proc.returncode}", flush=True)
            failures += int(proc.returncode != 0)
    raise SystemExit(int(failures > 0))


if __name__ == "__main__":
    main()
