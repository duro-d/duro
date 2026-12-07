#!/usr/bin/env python3
"""Run separate application-service processes against a shared Duro gateway."""

import argparse
from collections import Counter
import json
from pathlib import Path
import signal
import subprocess
import time


COUNTS = (
    "clients", "cap", "scheduled", "admitted", "sent", "completed", "ok", "ok_in_window",
    "dropped", "dropped_cap", "dropped_late", "dropped_end", "errors", "timeouts",
    "null_dispatched", "unique_scheduled", "unique_sent", "unique_ok", "tcp_connections_opened",
    "peak_tcp_connections", "peak_inflight",
)
OUTCOMES = ("", "schedule_", "lag_", "success_", "error_", "window_success_", "window_error_")


def save(path, data):
    temporary = path.with_suffix(".tmp")
    temporary.write_text(json.dumps(data, sort_keys=True, indent=2) + "\n")
    temporary.replace(path)


def combined_counts(rows, key):
    counts = Counter()
    for row in rows:
        counts.update(row[key])
    return dict(counts)


def aggregate(folders, dest, cap, clients):
    rows = [json.loads((folder / "summary.json").read_text()) for folder in folders]
    first = rows[0]
    shared = ("mode", "profile", "global_clients", "objects", "period_s", "duration_s",
              "timeout_s", "max_lag_ms", "prefix", "seed", "start_at_unix_ns",
              "start_utc", "end_utc", "shards", "service_layout_version")
    for index, row in enumerate(rows):
        if (row["shard_index"] != index or any(row[k] != first[k] for k in shared)
                or row["clients"] != (clients - 1 - index) // len(rows) + 1):
            raise ValueError(f"{folders[index]}: unexpected shard identity, schedule or configuration")
    if first["shards"] != len(rows) or first["global_clients"] != clients:
        raise ValueError("missing shards or wrong global population")

    result = {k: first[k] for k in shared}
    result.update({k: sum(row[k] for row in rows) for k in COUNTS})
    if result["clients"] != clients or result["cap"] != cap:
        raise ValueError("local populations or admission limits differ from the requested totals")
    for key in ("object_ok", "http_codes", "error_kinds"):
        result[key] = combined_counts(rows, key)
    for prefix in OUTCOMES:
        histogram = combined_counts(rows, prefix + "histogram_ns")
        bins = sorted((int(k), v) for k, v in histogram.items())
        count = sum(histogram.values())
        if count != sum(row[prefix + "sample_count"] for row in rows):
            raise ValueError(f"unaccounted samples in {prefix}histogram")
        result[prefix + "histogram_ns"] = histogram
        result[prefix + "sample_count"] = count
        for percentile in (50, 95, 99):
            rank = (count * percentile + 99) // 100
            cumulative = 0
            value = 0
            for upper_ns, frequency in bins:
                cumulative += frequency
                if cumulative >= rank:
                    value = upper_ns
                    break
            result[f"{prefix}p{percentile}_ms"] = value / 1e6

    last = max(rows, key=lambda row: row["wall_s"])
    result.update(services=len(rows), wall_s=last["wall_s"], drain_s=last["drain_s"],
                  drained_utc=last["drained_utc"], start_lag_ms=max(row["start_lag_ms"] for row in rows),
                  peak_aggregation="exact" if len(rows) == 1 else "sum_of_service_peaks_upper_bound",
                  target_rps=clients / first["period_s"] if first["mode"] != "closed" else 0,
                  goodput_rps=result["ok_in_window"] / first["duration_s"],
                  drained_goodput_rps=result["ok"] / last["wall_s"])
    seconds = []
    for folder in folders:
        for index, sample in enumerate(json.loads((folder / "seconds.json").read_text())):
            if sample["second"] != index:
                raise ValueError(f"{folder}: unexpected second index")
            if index == len(seconds):
                seconds.append(Counter())
            seconds[index].update({k: v for k, v in sample.items() if k != "second"})
    save(dest / "seconds.json", [dict(s, second=i) for i, s in enumerate(seconds)])
    save(dest / "summary.json", result)


def run(binary, services, lead_ms, flags):
    config = argparse.ArgumentParser(add_help=False, allow_abbrev=False)
    config.add_argument("-out", "--out", required=True, type=Path)
    config.add_argument("-clients", "--clients", required=True, type=int)
    config.add_argument("-cap", "--cap", type=int, default=1024)
    config.add_argument("-prefix", "--prefix", default=str(time.time_ns()))
    args, common = config.parse_known_args(flags)
    if services < 1 or services > min(args.clients, args.cap):
        raise ValueError("services must be 1..min(clients,cap)")
    if lead_ms < 1:
        raise ValueError("lead-ms must be positive")
    reserved = {"shards", "shard-index", "start-at-unix-ns", "start-file"}
    if any(token.lstrip("-").split("=")[0] in reserved for token in common):
        raise ValueError("services.py assigns shard identity and start time")
    root = args.out / "services"
    root.mkdir(exist_ok=False, parents=True)
    folders = [root / f"s{i:02d}" for i in range(services)]
    for folder in folders:
        folder.mkdir()
    start_file = root / "start-at-unix-ns.json"
    base = [str(binary), *common, "-clients", str(args.clients), "-prefix", args.prefix,
            "-shards", str(services), "-start-file", str(start_file)]
    children = []
    try:
        for i, folder in enumerate(folders):
            local_cap = args.cap // services + int(i < args.cap % services)
            cmd = [*base, "-shard-index", str(i), "-cap", str(local_cap), "-out", str(folder)]
            children.append(subprocess.Popen(cmd))
        save(root / "pids.json", {folder.name: p.pid for folder, p in zip(folders, children)})
        released = False
        while True:
            states = [p.poll() for p in children]
            for state, p in zip(states, children):
                if state not in (0, None):
                    raise subprocess.CalledProcessError(state, p.args)
            if not released and all((folder / "ready").exists() for folder in folders):
                save(start_file, time.time_ns() + lead_ms * 1_000_000)
                released = True
            if all(state == 0 for state in states):
                break
            time.sleep(.05)
    finally:
        for proc in children:
            if proc.poll() is None:
                proc.terminate()
        deadline = time.monotonic() + 2
        for proc in children:
            try:
                proc.wait(timeout=max(0, deadline - time.monotonic()))
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()
    aggregate(folders, args.out, args.cap, args.clients)


def terminate(signum, frame):
    raise SystemExit(128 + signum)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bin", required=True, type=Path)
    parser.add_argument("--services", required=True, type=int)
    parser.add_argument("--lead-ms", default=1000, type=int, help="time for child processes to start")
    parser.add_argument("flags", nargs=argparse.REMAINDER)
    options = parser.parse_args()
    if not options.flags or options.flags[0] != "--":
        parser.error("put -- before loadgen flags")
    signal.signal(signal.SIGTERM, terminate)
    run(options.bin, options.services, options.lead_ms, options.flags[1:])
