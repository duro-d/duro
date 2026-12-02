"""Recompute every quota balance and compare observed assignments with paired HRW runs."""

import argparse
import collections
import csv
import hashlib
import json
from pathlib import Path


def check(ok, detail):
    if not ok:
        raise ValueError(detail)


def read_csv(path):
    with path.open(newline="") as stream:
        return list(csv.DictReader(stream))


def write_csv(path, rows):
    with path.open("w", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=rows[0], lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)


def counter(text, name):
    return int(
        next(
            line.split()[1] for line in text.splitlines() if line.startswith(name + " ")
        )
    )


def verify_case(raw, row):
    n, policy, seed, objects = (
        int(row["workers"]),
        row["policy"],
        int(row["seed"]),
        int(row["objects"]),
    )
    case = raw / f"{policy}-n{n}-s{seed}"
    membership = json.loads((case / "membership.json").read_text())
    check(len(membership) == len(set(membership.values())) == n, case)
    records = read_csv(case / "operations.csv")
    balances, reads, spends = {}, {}, []
    phase_counts = collections.Counter()
    for r in records:
        idx = int(r["object_index"])
        phase_counts[r["phase"]] += 1
        check(
            r["status"] == "200" and r["code"] == "OK" and r["checked_ok"] == "1",
            (case, r),
        )
        if r["operation"] == "create":
            check(idx not in balances and 0 <= idx < objects, (case, r))
            balances[idx] = 10000
        else:
            if r["operation"] == "invoke":
                amount = int(r["amount"])
                check(1 <= amount <= 3, (case, r))
                balances[idx] -= amount
                spends.append((r["phase"], idx, amount))
            elif r["operation"] == "read":
                check(idx not in reads, (case, r))
                reads[idx] = int(r["observed_remaining"])
            else:
                raise ValueError(r)
            check(
                int(r["observed_remaining"])
                == int(r["expected_remaining"])
                == balances[idx],
                (case, r),
            )
    check(reads == balances and len(reads) == objects, case)
    check(
        sum(reads.values())
        == int(row["actual_final_sum"])
        == int(row["expected_final_sum"]),
        case,
    )
    check(
        phase_counts == dict.fromkeys(["create", "read", "uniform", "skew"], objects),
        case,
    )
    ids, tree = [], {}
    for line in (case / "router.log").read_text().splitlines():
        try:
            event = json.loads(line)
        except ValueError:
            continue
        if event.get("operation") == "create" and event.get("code") == "OK":
            obj = event["object_id"]
            worker = event["worker_id"]
            check(obj not in tree and worker in membership, case)
            ids.append(obj)
            tree[obj] = worker
    check(len(tree) == objects, case)
    digest = hashlib.sha256(
        json.dumps([ids, spends], separators=(",", ":")).encode()
    ).hexdigest()
    check(digest == row["workload_sha256"], case)
    allocation = collections.Counter(tree.values())
    observed = {
        r["worker_id"]: int(r["initial_objects"]) for r in read_csv(case / "owners.csv")
    }
    check(observed == {w: allocation[w] for w in membership}, case)
    metrics = (case / "metrics.txt").read_text()
    counters = [
        counter(metrics, x)
        for x in ["duro_routing_hrw_fallbacks_total", "duro_routing_moves_total"]
    ]
    return tree, counters


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("raw", type=Path, nargs="+")
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    cases, trees, workloads = [], {}, {}
    for raw in args.raw:
        check(json.loads((raw / "failed.json").read_text()) == [], raw)
        environment = json.loads((raw / "environment.json").read_text())
        mode = environment.get("start_mode", "cold")
        rows = read_csv(raw / "summary.csv")
        keys = {(int(r["workers"]), r["policy"], int(r["seed"])) for r in rows}
        check(
            keys == {tuple(x) for x in environment["cases"]} and len(keys) == len(rows),
            raw,
        )
        for row in rows:
            n, policy, seed = int(row["workers"]), row["policy"], int(row["seed"])
            key = (mode, n, policy, seed)
            check(key not in trees, key)
            check(row["errors"] == "0", key)
            tree, counts = verify_case(raw, row)
            trees[key] = tree
            check(
                workloads.setdefault(seed, (row["workload_sha256"], set(tree)))
                == (row["workload_sha256"], set(tree)),
                key,
            )
            cases.append(
                {"start": mode, **row, "fallbacks": counts[0], "moves": counts[1]}
            )
    check(
        len(set.union(*(ids for _, ids in workloads.values())))
        == sum(len(ids) for _, ids in workloads.values()),
        "corpora overlap",
    )
    covered = collections.defaultdict(set)
    counts = collections.defaultdict(list)
    for row in cases:
        key = (row["start"], int(row["workers"]), row["policy"])
        seed = int(row["seed"])
        tree = trees[(*key, seed)]
        paired = trees[(key[0], key[1], "hrw", seed)]
        row["differ_from_paired_hrw"] = sum(
            paired[obj] != worker for obj, worker in tree.items()
        )
        covered[key].update(tree.values())
        counts[key].append(row)
    summary = []
    for (mode, n, policy), rows in sorted(counts.items()):
        occupied = [int(r["unique_initial"]) for r in rows]
        summary.append(
            {
                "start": mode,
                "workers": n,
                "policy": policy,
                "corpora": len(rows),
                "min_selected": min(occupied),
                "max_selected": max(occupied),
                "selected_across_corpora": len(covered[(mode, n, policy)]),
                "checked_requests": sum(
                    sum(
                        int(r[col])
                        for col in [
                            "create_ok",
                            "uniform_spend_ok",
                            "skew_spend_ok",
                            "read_ok",
                        ]
                    )
                    for r in rows
                ),
                "errors": sum(int(r["errors"]) for r in rows),
                "fallbacks": sum(r["fallbacks"] for r in rows),
                "moves": sum(r["moves"] for r in rows),
                "differ_from_paired_hrw": sum(
                    r["differ_from_paired_hrw"] for r in rows
                ),
            }
        )
    args.out.mkdir(parents=True, exist_ok=False)
    write_csv(
        args.out / "cases.csv",
        sorted(
            cases,
            key=lambda r: (r["start"], int(r["workers"]), r["policy"], int(r["seed"])),
        ),
    )
    write_csv(args.out / "coverage.csv", summary)
    print(
        f"Checked {len(cases)} trials, {sum(r['checked_requests'] for r in summary)} HTTP create/invoke/read responses, {len(workloads)} distinct corpora."
    )


if __name__ == "__main__":
    main()
