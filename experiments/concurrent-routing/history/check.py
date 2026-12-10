#!/usr/bin/env python3
"""Verify the real-time order of unit spends recorded by the move experiment."""
import argparse
import itertools
import json
import shutil
import sys
import tempfile
from collections import defaultdict
from contextlib import redirect_stdout
from pathlib import Path

sys.dont_write_bytecode = True
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "move"))
from summarize import load_csv, save_csv, summarize


def intervals(folder, obj):
    attempts = defaultdict(list)
    for row in load_csv(folder / "traffic.csv"):
        if row["object"] == obj:
            if not 0 <= row["start_ns"] <= row["end_ns"]:
                raise ValueError(f"{folder.name}/{obj}/{row['id']}: invalid timestamps")
            attempts[row["id"]].append(row)

    operations = []
    for key, calls in attempts.items():
        # All timestamps share the driver's monotonic origin. A retry or a replay
        # can confirm the operation but cannot move its first invocation forward.
        first_ok = min((c for c in calls if c["status"] == 200), key=lambda c: c["end_ns"])
        operations.append(dict(id=key, start_ns=min(c["start_ns"] for c in calls),
                               end_ns=first_ok["end_ns"], remaining=first_ok["remaining"]))
    return sorted(operations, key=lambda x: x["start_ns"])


def ordered_pairs(operations):
    for earlier, later in itertools.combinations(operations, 2):
        if earlier["end_ns"] < later["start_ns"]:
            yield earlier, later


def check_order(operations):
    pairs = 0
    for earlier, later in ordered_pairs(operations):
        pairs += 1
        if earlier["remaining"] <= later["remaining"]:
            raise ValueError(f"{earlier['id']} ended at {earlier['end_ns']} ns with {earlier['remaining']}, "
                             f"{later['id']} started at {later['start_ns']} ns with {later['remaining']}")
    return pairs


def check_receipts(raw, tmp):
    with redirect_stdout(sys.stderr):
        summarize(raw, tmp)


def negative_control(raw, tmp, case):
    # Keep successful replies, repeats and audit receipts mutually consistent.
    # The unmodified per-ID and balance checker must still accept this counterexample.
    changed = tmp / "changed"
    shutil.copytree(raw, changed)
    folder = changed / case
    earlier, later = next(ordered_pairs(intervals(folder, "subject")))
    swap = {earlier["id"]: later["remaining"], later["id"]: earlier["remaining"]}
    for name in ("traffic.csv", "audit.csv"):
        rows = load_csv(folder / name)
        for row in rows:
            if row["object"] == "subject" and row["id"] in swap and row["status"] == 200:
                row["remaining"] = swap[row["id"]]
        save_csv(folder / name, rows)

    check_receipts(changed, tmp / "changed-summary")
    try:
        check_order(intervals(folder, "subject"))
    except ValueError as exc:
        return dict(case=case, object="subject", original=[earlier, later], swapped_remaining=swap,
                    receipts_and_balance="passed", order="rejected", witness=str(exc))
    raise RuntimeError("The order check accepted the swapped outcomes")


def main(raw):
    env = json.loads((raw / "environment.json").read_text())
    results = []
    with tempfile.TemporaryDirectory() as work:
        tmp = Path(work)
        check_receipts(raw, tmp / "observed-summary")
        for seed in env["seeds"]:
            for mode in ("stable", "move"):
                case = f"{seed}-{mode}"
                for obj in ("subject", "neighbor"):
                    ops = intervals(raw / case, obj)
                    try:
                        pairs = check_order(ops)
                    except ValueError as exc:
                        raise SystemExit(f"{case}/{obj}: {exc}") from exc
                    results.append(dict(case=case, object=obj, spends=len(ops), ordered_pairs=pairs))
        control = negative_control(raw, tmp, f"{env['seeds'][0]}-move")
    print(json.dumps(dict(git=env["git"], histories=results, negative_control=control), indent=2))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("series", type=Path)
    main(parser.parse_args().series)
