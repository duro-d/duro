"""Run individual points and restartable matrices. Requires a local Linux Docker daemon."""

import argparse
import gzip
import json
import shutil
import subprocess as sp
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from lab import ROOT, Lab, build, eventually, request
from verify import INITIAL, describe, examples, reconcile, rows

SCENARIOS = [
    "uniform",
    "skew",
    "rotate",
    "hot",
    "independent",
    "cold",
    "duplicate",
    "overload",
    "move",
    "failure",
]
CPU = 6000000


def owner(lab):
    name, epoch = lab.sql(
        "select convert_from(worker_id,'UTF8'),epoch from objects where object_id='b0'"
    ).split("|")
    return name, int(epoch)


def worker_id(lab, name):
    for line in lab.compose("logs", "--no-log-prefix", "--no-color", name).splitlines():
        if line.startswith("{"):
            row = json.loads(line)
            if row.get("operation") == "start":
                return row["worker_id"]
    raise ValueError(name)


def inject(lab, scenario, count, previous, victim):
    event = {"start": time.time(), "previous": previous}
    if scenario == "move":
        new = f"worker{count + 1}"
        lab.compose("up", "-d", "--no-deps", "--no-build", new)
        eventually(lambda: request("http://" + lab.metrics[new] + "/readyz")[0] == 200)
        lab.groups()
        target = worker_id(lab, new)
        event.update(target=target, ready=time.time())

        def move():
            if owner(lab)[0] == target:
                return True
            return (
                request(
                    lab.control + "/admin/move", {"object_id": "b0", "target": target}, lab.admin
                )[0]
                == 204
            )

        eventually(move)
    else:
        lab.compose("kill", victim)
    event["injected"] = time.time()
    event["current"] = eventually(lambda: p if (p := owner(lab))[1] > previous[1] else None, 35)
    event["changed"] = time.time()
    assert event["current"][0] != previous[0]
    if scenario == "move":
        assert event["current"][0] == target
    return event


def phase(lab, path, config, prefix, length, scenario, rate):
    file = path / f"{prefix}-{scenario}.csv.gz"
    proc = lab.load(
        "-scenario",
        scenario,
        "-seconds",
        length,
        "-rate",
        rate,
        "-out",
        file,
        "-iterations",
        config["iterations"],
        "-active",
        config["active"],
        "-seed",
        config["seed"],
        "-prefix",
        prefix,
        stdout=sp.PIPE,
    )
    return file, proc


def point(lab, path, cfg, balances, index, workers):
    path.mkdir(exist_ok=True)
    (path / "config.json").write_text(json.dumps(cfg))
    scenario, rate, seconds = cfg["scenario"], cfg["rate"], cfg["seconds"]
    files = []
    if cfg["warm"] and scenario != "cold":
        prefix = f"w{index}-"
        file, proc = phase(lab, path, cfg, prefix, cfg["warm"], "uniform", rate)
        assert proc.wait() == 0
        files.append((prefix, file))
    action = scenario in ("move", "failure")
    if action:
        previous = owner(lab)
        victim = workers.get(previous[0], f"worker{cfg['workers'] + 1}")
    before = lab.database()
    lab.groups()
    prefix = f"r{index}-"
    with gzip.open(path / "monitor.jsonl.gz", "wt") as out, ThreadPoolExecutor(1) as tasks:

        def record():
            print(json.dumps(lab.sample(), separators=(",", ":")), file=out)

        record()
        file, proc = phase(lab, path, cfg, prefix, seconds, scenario, rate)
        start = int(proc.stdout.readline()) / 1e6
        event = None
        while proc.poll() is None:
            if action and event is None and time.time() - start >= seconds / 5:
                event = tasks.submit(inject, lab, scenario, cfg["workers"], previous, victim)
            try:
                proc.wait(timeout=1)
            except sp.TimeoutExpired:
                pass
            record()
            if shutil.disk_usage(ROOT).free < 2 * 1024**3:
                proc.terminate()
                proc.wait()
                raise RuntimeError("disk safety limit")
        assert proc.returncode == 0
        if action:
            assert event
            event = event.result()
            assert event["injected"] < start + seconds
            finishes = [
                start + end / 1e6
                for _, obj, op, _, sent, end, _, v in rows(file)
                if obj == 0 and op == "invoke" and v >= 0 and start + sent / 1e6 > event["changed"]
            ]
            assert finishes, event
            event["confirmed"] = min(finishes)
    after = lab.database()
    files.append((prefix, file))
    summary = describe(file, seconds)
    assert summary["outcomes"]["ok"] > 0
    assert summary["offered"] * seconds >= rate * seconds - 0.01
    print(path.name, summary["success"], summary["p99"], summary["outcomes"], flush=True)
    summary.update(start=start, event=event, before=before, after=after)
    (path / "stats.json").write_text(json.dumps(summary))
    # Avoid injecting another large workload after a catastrophic outage.
    # The receipt snapshot covers the whole project, so only use it on
    # the first point. It cannot turn a failed run into a completed one.
    if index == 0 and summary["outcomes"]["error"] >= 10000:
        from failed import capture

        capture(lab, path, balances, files)
        raise RuntimeError("mass failure, see diagnostic.json")
    reconcile(lab, files, balances, cfg["iterations"], cfg["seed"], path / "verified.json")


def matrix(args):
    full = args.suite == "full"
    default = (100000, 10000, 60, 300, 3) if full else (100, 50, 2, 6, 1)
    stored, active, warm, seconds, reps = [
        a if a is not None else b
        for a, b in zip((args.stored, args.active, args.warm, args.seconds, args.reps), default)
    ]
    assert stored >= active >= 5 and seconds > 0 and warm >= 0 and reps > 0
    assert args.rate > 0 and args.iterations >= 0 and 0 <= args.seed <= 2**31 - 1
    for rep in range(reps):
        groups = [(w, p) for w in (2, 1, 4) for p in ("hrw", "load")]
        if args.suite == "one":
            groups = [(args.workers, args.policy)]
        if rep % 2:
            groups.reverse()
        for w, p in groups:
            assert args.suite != "one" or args.scenario != "failure" or w >= 2
            base = {
                "workers": w,
                "policy": p,
                "seed": args.seed,
                "active": active,
                "stored": stored,
                "rep": rep,
                "warm": warm,
                "seconds": seconds,
                "revision": args.revision,
            }
            normal = (150, 110) if w == 1 else (220, 160)
            cases = [("uniform", normal[0], 0), ("uniform", normal[1], CPU), ("skew", normal[0], 0)]
            if full:
                cases += [("skew", normal[1], CPU), ("uniform", 320, 0), ("uniform", 320, CPU)]
            if w == 2:
                cases = (
                    [("cold", 120, 0)]
                    + cases
                    + [
                        ("rotate", 150, 0),
                        ("hot", 35, 0),
                        ("independent", 120, 0),
                        ("duplicate", 60, 0),
                        ("overload", 55, 0),
                        ("move", 70, 0),
                        ("failure", 35, 0),
                    ]
                )
            if args.suite == "one":
                cases = [(args.scenario, args.rate, args.iterations)]
            points = [
                dict(
                    base,
                    scenario=s,
                    rate=r,
                    iterations=it,
                    seconds=max(
                        seconds,
                        22
                        if s == "failure"
                        else 10
                        if s == "move"
                        else 8
                        if s == "overload"
                        else 1,
                    ),
                )
                for s, r, it in cases
            ]
            if args.suite == "quick" and w == 2 and p == "hrw":
                points[4:4] = [
                    dict(
                        base,
                        scenario="uniform",
                        rate=320,
                        iterations=0,
                        warm=5,
                        seconds=20,
                        trial=i,
                    )
                    for i in range(3)
                ]
            tag = f"{rep}-{w}-{p}"
            if full or args.suite == "one":
                for i, cfg in enumerate(points):
                    yield tag + f"-{i}", [cfg]
            else:
                yield tag, points


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("suite", choices=["one", "quick", "full"])
    parser.add_argument("output", type=Path)
    parser.add_argument(
        "--bins", type=Path, help="existing release binaries (routing, storage, load)"
    )
    parser.add_argument(
        "--revision", default=sp.check_output(["git", "rev-parse", "HEAD"], text=True).strip()
    )
    parser.add_argument("--workers", type=int, choices=[1, 2, 4], default=2)
    parser.add_argument("--policy", choices=["hrw", "load"], default="hrw")
    parser.add_argument("--scenario", choices=SCENARIOS, default="uniform")
    for option, value in {
        "rate": 220,
        "seed": 19,
        "iterations": 0,
        "stored": None,
        "active": None,
        "warm": None,
        "seconds": None,
        "reps": None,
    }.items():
        parser.add_argument("--" + option, type=int, default=value)
    args = parser.parse_args()
    args.output.mkdir(parents=True, exist_ok=True)
    if not __debug__:
        raise RuntimeError("enable Python assertions")
    with tempfile.TemporaryDirectory() as tmp:
        bins = args.bins.resolve() if args.bins else Path(tmp)
        if not args.bins:
            build(bins)
        for tag, points in matrix(args):
            group = args.output / tag
            group.mkdir(exist_ok=True)
            marker = group / "done.json"
            if marker.exists():
                assert json.loads(marker.read_text()) == points
                continue
            first = points[0]
            (group / "plan.json").write_text(json.dumps(points))
            count = first["workers"]
            lab = Lab(
                Path(tmp),
                bins,
                count,
                first["policy"],
                any(c["scenario"] == "move" for c in points),
            )
            try:
                lab.start()
                workers = {worker_id(lab, f"worker{i}"): f"worker{i}" for i in range(1, count + 1)}
                assert len(workers) == count
                lab.prepare(first["stored"], group / "prepare.jsonl")
                assert lab.database()["objects"] == first["stored"]
                balances = dict.fromkeys(range(first["active"]), INITIAL)
                for i, cfg in enumerate(points):
                    point(lab, group / f"{i}-{cfg['scenario']}", cfg, balances, i, workers)
                examples(lab)
                pending = group / "done.tmp"
                pending.write_text(json.dumps(points))
                pending.replace(marker)
            finally:
                lab.close()


if __name__ == "__main__":
    main()
