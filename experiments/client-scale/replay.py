#!/usr/bin/env python3
"""Replay client-scale manifest rows sequentially into a new or empty raw directory."""

import argparse
import json
from pathlib import Path
import re
import signal
import subprocess
import sys
import time
from typing import NamedTuple

HERE = Path(__file__).resolve().parent
sys.dont_write_bytecode = True
from stand import e2e


class Case(NamedTuple):
    phase: str
    mode: str
    profile: str
    clients: str
    duration: str
    period: str
    seed: str
    cap: str
    max_lag: str
    warmup: str
    name: str
    router_limit: str = "256"
    services: str = "direct"

    @property
    def key(self):
        return self.phase + "/" + self.name


def parse_manifest(path, match):
    selected, seen = [], set()
    for number, line in enumerate(path.read_text().splitlines(), 1):
        fields = line.partition("#")[0].split()
        if not fields or tuple(fields) in (Case._fields, Case._fields[:-1], Case._fields[:-2]):
            continue
        if len(fields) not in (11, 12, 13):
            raise ValueError(f"{path}:{number}: expected 11 to 13 columns, found {len(fields)}")
        case = Case(*fields)
        if not all(re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9_.-]*", s) for s in (case.phase, case.name)):
            raise ValueError(f"{path}:{number}: invalid phase or case name")
        if case.mode not in ("open", "closed", "echo", "null") or case.profile not in ("hot", "spread"):
            raise ValueError(f"{path}:{number}: unknown mode or profile")
        if case.router_limit not in ("256", "512"):
            raise ValueError(f"{path}:{number}: router_limit must be 256 or 512")
        if case.services not in ("0", "direct") and not re.fullmatch(r"[1-9][0-9]*", case.services):
            raise ValueError(f"{path}:{number}: services must be direct, 0, or a positive integer")
        if case.mode in ("null", "echo") and case.warmup not in ("0", "0s"):
            raise ValueError(f"{path}:{number}: standalone controls require zero warmup")
        if case.key in seen:
            raise ValueError(f"{path}:{number}: duplicate case {case.key}")
        seen.add(case.key)
        if match.search(case.key):
            selected.append(case)
    if not selected:
        raise ValueError("no manifest row matches the selection")
    return selected


def command(case, binary, dest, trace_requests=False):
    grouped = case.services not in ("0", "direct")
    flags = {"mode": case.mode, "profile": case.profile, "clients": case.clients, "objects": "32",
             "duration": case.duration, "period": case.period, "seed": case.seed, "cap": case.cap,
             "max-lag": case.max_lag, "out": str(dest)}
    if case.mode in ("null", "echo"):
        cmd = [str(binary / "loadgen")]
        if grouped:
            cmd = [sys.executable, str(HERE / "services.py"), "--bin", cmd[0],
                   "--services", case.services, "--"]
        prefix = "-"
        flags["prefix"] = case.name
    else:
        cmd = [sys.executable, str(HERE / "stand.py"), "--bin", str(binary)]
        prefix = "--"
        flags["warmup"] = case.warmup
        if grouped:
            flags["services"] = case.services
    for key, value in flags.items():
        cmd.extend((prefix + key, value))
    if trace_requests:
        if case.mode in ("null", "echo"):
            raise ValueError(f"{case.key}: --trace-requests requires a stand")
        cmd.append("--trace-requests")
    return cmd


def replay(cases, args):
    root = args.out.resolve()
    if root.exists() and (not root.is_dir() or any(root.iterdir())):
        raise ValueError(f"output directory must be new or empty: {root}")
    bins = {"256": args.bin.resolve()}
    if args.bin_limit512:
        bins["512"] = args.bin_limit512.resolve()
    if args.bin_client_p1:
        bins["runtime_control"] = args.bin_client_p1.resolve()
    selected = {}
    for case in cases:
        key = case.router_limit
        if case.phase == "runtime_control":
            if case.router_limit != "256":
                raise ValueError(f"{case.key}: runtime_control uses the baseline router")
            key = "runtime_control"
        if key not in bins:
            option = "--bin-client-p1" if key == "runtime_control" else "--bin-limit512"
            raise ValueError(f"{case.key} requires {option}")
        selected[case] = bins[key]
    if any(c.mode in ("open", "closed") for c in cases):
        subprocess.run(["docker", "image", "inspect", e2e.ETCD], check=True, stdout=subprocess.DEVNULL)

    root.mkdir(exist_ok=True, parents=True)
    failed = False
    with (root / "replay.jsonl").open("x") as journal:
        for case in cases:
            dest = root / case.phase / case.name
            cmd = command(case, selected[case], dest, args.trace_requests)
            record = dict(case=case.key, router_limit=int(case.router_limit), services=case.services,
                          argv=cmd, started=time.time())
            print(f"Starting {case.key}", flush=True)
            try:
                if dest.exists():
                    raise FileExistsError(dest)
                proc = subprocess.Popen(cmd, start_new_session=True, text=True,
                                        stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
                try:
                    record["output"] = proc.communicate()[0]
                except (KeyboardInterrupt, SystemExit):
                    proc.terminate()  # stand.py will stop the router, mock and etcd.
                    record["output"] = proc.communicate()[0]
                    record["exit"] = proc.returncode
                    raise
                record["exit"] = proc.returncode
            except OSError as exc:
                record.update(exit=1, output=str(exc))
            finally:
                record["finished"] = time.time()
                print(json.dumps(record), file=journal, flush=True)
            if record["exit"]:
                failed = True
                print(f"{case.key} failed: {record['output']}", file=sys.stderr, flush=True)
    return int(failed)


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter,
                                     epilog="Manifest example:\n" + " ".join(Case._fields) +
                                     "\nservices open spread 100000 10s 10s 731 1024 20ms 1s spread-k4 256 4")
    parser.add_argument("--manifest", type=Path, required=True)
    parser.add_argument("--bin", type=Path, required=True, help="directory with router, mock and loadgen")
    parser.add_argument("--bin-limit512", type=Path, help="binaries for rows with router_limit=512")
    parser.add_argument("--bin-client-p1", type=Path, help="client GOMAXPROCS=1 binaries for phase runtime_control")
    parser.add_argument("--out", type=Path, required=True, help="new or empty raw output directory")
    parser.add_argument("--match", default=".", help="regular expression matched against phase/name")
    parser.add_argument("--trace-requests", action="store_true", help="reconcile measured attempts with fixture receipts")
    args = parser.parse_args()
    def terminate(signum, frame):
        raise SystemExit(128 + signum)
    signal.signal(signal.SIGTERM, terminate)
    try:
        cases = parse_manifest(args.manifest, re.compile(args.match))
        return replay(cases, args)
    except (ValueError, OSError, re.error, subprocess.CalledProcessError) as exc:
        parser.exit(1, f"{exc}\n")


if __name__ == "__main__":
    sys.exit(main())
