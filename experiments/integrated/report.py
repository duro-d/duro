"""Recompute the evidence tables from completed run.py projects."""

import argparse
import csv
import json
import statistics
from hashlib import sha256
from pathlib import Path

from verify import INITIAL, describe, history, rows, trace, validate


def read(path):
    return json.loads(path.read_text())


def profile(file):
    with trace(file) as data:
        samples = list(map(json.loads, data))
    a, b = samples[0], samples[-1]
    duration = b["time"] - a["time"]
    gauges = {}
    devices = ["router", "storage", "pg", "worker", "etcd"]
    for prefix in devices:
        common = [
            k
            for k in a.keys() & b.keys()
            if k.startswith(prefix) and "cpu_us" in a[k] and "cpu_us" in b[k]
        ]
        gauges["cpu_" + prefix] = (
            round(sum(b[k]["cpu_us"] - a[k]["cpu_us"] for k in common) / duration / 1e6, 3)
            if common
            else None
        )
        gauges["mem_" + prefix] = max(
            sum(d.get("memory", 0) for k, d in s.items() if k.startswith(prefix)) for s in samples
        )

    def metric(d, part, key):
        return d.get(part, {}).get("metrics", {}).get(key, 0)

    def delta(part, key):
        return metric(b, part, key) - metric(a, part, key)

    def diff(key):
        return sum(delta(k, key) for k in a.keys() & b.keys() if k.startswith("worker"))

    def ratio(total, n):
        return round(total / n, 4) if n else None

    gauges["waiting_peak"] = max(
        sum(
            metric(s, k, 'duro_worker_current{kind="waiting"}') for k in s if k.startswith("worker")
        )
        for s in samples
    )
    for stage in ["js", "commit", "load", "queue"]:

        def stage_value(kind, stage=stage):
            return diff(f'duro_worker_stage_seconds_{kind}{{stage="{stage}"}}')

        gauges[stage + "_ms"] = ratio(1000 * stage_value("sum"), stage_value("count"))
    work = [
        delta(k, 'duro_worker_requests_total{operation="invoke",result="OK"}')
        for k in a.keys() & b.keys()
        if k.startswith("worker")
    ]
    gauges["max_share"] = ratio(max(work, default=0), sum(work))
    for k in ["state_hit", "state_miss", "code_hit", "code_miss"]:
        gauges[k] = diff('duro_worker_events_total{event="' + k + '"}')
    for k in [
        "cache_hits_total",
        "cache_misses_total",
        "moves_total",
        "recoveries_total",
    ]:
        gauges[k] = delta("router", "duro_routing_" + k)
    for column, key in [
        ("probe_http", "duro_storage_patroni_probe_seconds_count"),
        ("probe_checks", "duro_storage_patroni_checks_total"),
        ("renewed_leases_total", "duro_routing_renewed_leases_total"),
    ]:
        module = "router" if key.startswith("duro_routing") else "storage"
        gauges[column] = delta(module, key) if key in b[module]["metrics"] else None
    for kind in ["commit", "statement"]:

        def sql(stat, kind=kind):
            return delta(
                "storage", f'duro_storage_sql_duration_seconds_{stat}{{kind="{kind}",result="ok"}}'
            )

        gauges["sql_" + kind] = sql("count")
        gauges["sql_" + kind + "_ms"] = ratio(1000 * sql("sum"), sql("count"))
    gauges["pool_ms"] = round(
        delta("storage", 'duro_storage_pool_acquire_duration_seconds_sum{result="ok"}') * 1000, 3
    )
    return gauges


def audit(group, label):
    points = read(group / "done.json")
    balances = dict.fromkeys(range(points[0]["active"]), INITIAL)
    for i, cfg in enumerate(points):
        path = group / f"{i}-{cfg['scenario']}"
        assert read(path / "config.json") == cfg
        files = []
        if cfg["warm"] and cfg["scenario"] != "cold":
            files.append((f"w{i}-", path / f"w{i}--uniform.csv.gz"))
        file = path / f"r{i}--{cfg['scenario']}.csv.gz"
        files.append((f"r{i}-", file))
        result = read(path / "verified.json")
        validate(history(files), balances, result)
        stats = read(path / "stats.json")
        summary = describe(file, cfg["seconds"])
        for k, v in summary.items():
            assert stats[k] == v, (path, k)
        n = cfg["seconds"]
        offered = cfg["rate"] * (n + (3 * n // 4 - n // 4) * 9 * (cfg["scenario"] == "overload"))
        assert sum(summary["outcomes"].values()) == offered
        if len(files) > 1:
            assert sum(1 for _ in rows(files[0][1])) == cfg["warm"] * cfg["rate"]
        schedule = sorted(r[:4] for r in rows(file))
        signature = sha256(str(schedule).encode()).hexdigest()
        row = dict(
            series=label, point=path.relative_to(group.parent).as_posix(), schedule=signature, **cfg
        )
        row.update(
            {k: v for k, v in summary.items() if k not in ["timeline", "outcomes", "attempts"]}
        )
        for k in ["ok", "error", "domain", "missed"]:
            row[k] = summary["outcomes"].get(k, 0)
        row["attempts"] = sum(summary["attempts"].values())
        row["timeouts"] = sum(v for k, v in summary["attempts"].items() if "TIMEOUT" in k)
        row["overloaded"] = summary["attempts"].get("OVERLOADED", 0)
        row["resolved"] = len(result["resolved"])
        row["unresolved"] = result["unresolved"]
        row["verified_mutations"] = result["mutations"]
        for k in ["wal", "database", "transactions", "receipts", "indexes"]:
            row[k] = stats["after"][k] - stats["before"][k]
        for stage in ["before", "after"]:
            db = stats[stage]
            assert db["fsync"] == db["sync"] == "on" and db["standbys"]
            assert any(r[1:3] == ["sync", "streaming"] for r in db["replication"])
        row["live"] = stats["after"]["live"]
        ev = stats["event"]
        if ev:
            assert ev["previous"][1] < ev["current"][1] and ev["previous"][0] != ev["current"][0]
            for k in ["injected", "changed", "confirmed"]:
                row[k] = round(ev[k] - ev["start"], 3)
        row.update(profile(path / "monitor.jsonl.gz"))
        yield row


def table(path, data):
    with path.open("w") as f:
        writer = csv.DictWriter(
            f, fieldnames=list(dict.fromkeys(k for row in data for k in row)), lineterminator="\n"
        )
        writer.writeheader()
        writer.writerows(data)


def plot(path, results):
    bars = []
    for label in ["base", "after"]:
        trials = [r for r in results if r["series"] == label and "trial" in r]
        if not trials:
            return
        bars.append([r["success"] for r in trials])
    text = [
        '<svg xmlns="http://www.w3.org/2000/svg" width="760" height="226" viewBox="0 0 760 226">',
        '<rect width="760" height="226" fill="#fafafa"/>',
        '<g font-family="sans-serif" fill="#1e293b" font-size="16">',
        '<text x="20" y="30" font-size="19" font-weight="bold">Подтверждения в секунду при входе 320/с</text>',
        '<text x="20" y="55">HRW · 2 исполнителя · медиана и диапазон трёх окон по 20 с</text>',
    ]
    for i, (values, name, color) in enumerate(zip(bars, ["До", "После"], ["#66758a", "#04796c"])):
        y = 105 + i * 64
        median = statistics.median(values)
        text.extend(
            [
                f'<text x="20" y="{y + 5}">{name}</text>',
                f'<rect x="95" y="{y - 16}" width="{median * 1.5}" height="32" fill="{color}"/>',
                f'<path d="M {95 + min(values) * 1.5} {y} H {95 + max(values) * 1.5}" stroke="#111827" stroke-width="3"/>',
                f'<text x="590" y="{y + 5}" font-size="16">{median:.2f} оп/с</text>',
            ]
        )
        for v in values:
            text.append(
                f'<circle cx="{95 + v * 1.5}" cy="{y}" r="5" fill="#fff" stroke="#111827" stroke-width="2"/>'
            )
    path.write_text("\n".join(text + ["</g></svg>"]) + "\n")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path, help="directory containing base/ and after/")
    parser.add_argument("out", type=Path)
    args = parser.parse_args()
    args.out.mkdir(parents=True, exist_ok=True)
    data = []
    signatures = {}
    configs = {}
    groups = {}
    for name in ("base", "after"):
        groups[name] = {m.parent.name for m in (args.root / name).glob("*/done.json")}
        for marker in sorted((args.root / name).glob("*/done.json")):
            for row in audit(marker.parent, name):
                config = tuple(
                    row[k]
                    for k in (
                        "rate",
                        "seconds",
                        "warm",
                        "workers",
                        "policy",
                        "scenario",
                        "iterations",
                        "seed",
                        "stored",
                        "active",
                    )
                )
                assert configs.setdefault(row["point"], config) == config, row["point"]
                signature = signatures.setdefault(row["point"], row["schedule"])
                assert signature == row["schedule"], row["point"]
                data.append(row)
    assert data
    if groups["base"] and groups["after"]:
        assert groups["base"] == groups["after"], "unmatched groups"
    table(args.out / "points.csv", data)
    plot(args.out / "throughput.svg", data)
    print(
        "verified",
        len(data),
        "points",
        sum(r["verified_mutations"] for r in data),
        "mutations including warmup and reconciliation",
    )


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("enable Python assertions")
    main()
