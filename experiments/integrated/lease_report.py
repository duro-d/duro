"""Estimate page service demand, keeping direct sweep timings separate."""

import csv
import json
import sys
from pathlib import Path

from verify import trace


def summarize(path):
    with trace(path) as f:
        samples = list(map(json.loads, f))
    initial = samples[0]
    start = initial["data"]["time"]
    for entry in samples:
        data, db = entry["data"], entry["db"]
        metrics = data["router"]["metrics"]
        row = {
            "seconds": round(data["time"] - start, 2),
            "objects": db["objects"],
            "live": db["live"],
            "expired": db["objects"] - db["live"],
            "database": db["database"],
            "wal": db["wal"] - initial["db"]["wal"],
            "free": entry.get("free"),
            "renewed": metrics.get("duro_routing_renewed_leases_total"),
            "scan_s": metrics.get("duro_routing_renewal_scan_seconds"),
            "failures": metrics.get("duro_routing_renewal_failures_total"),
        }
        for rpc in ("ListPlacements", "ConfirmAssignments", "RenewLeases"):
            for kind in ("sum", "count"):
                row[f"{rpc}_{kind}"] = sum(
                    v
                    for k, v in metrics.items()
                    if k.startswith(f"duro_routing_rpc_seconds_{kind}{{")
                    and f'/{rpc}",status="OK"' in k
                )
        yield row


def page_rates(rows):
    a, b = [min(rows, key=lambda x: abs(x["objects"] - target)) for target in (16000, 24000)]
    dt = b["seconds"] - a["seconds"]
    if dt <= 0 or a["objects"] < 15000 or b["objects"] < 23000:
        return

    def diff(key):
        return b[key] - a[key]

    print(a["objects"], "→", b["objects"], round(dt, 2), "s", round(diff("wal") / dt), "B/s WAL")
    for rpc in ("ListPlacements", "ConfirmAssignments", "RenewLeases"):
        calls = diff(rpc + "_count")
        if calls:
            print(
                rpc,
                round(calls / dt, 3),
                "RPC/s",
                round(1000 * diff(rpc + "_sum") / calls, 3),
                "ms",
            )


def plot(output, rows):
    points = [(r["objects"], r["scan_s"]) for r in rows if r["scan_s"] is not None]
    if not points:
        return
    width = max(10000, ((max(x for x, _ in points) + 9999) // 10000) * 10000)
    height = max(10, max(y for _, y in points))

    def px(x):
        return 58 + 650 * x / width

    def py(y):
        return 267 - 200 * y / height

    svg = [
        '<svg xmlns="http://www.w3.org/2000/svg" width="760" height="330" viewBox="0 0 760 330">',
        '<rect width="760" height="330" fill="#fafafa"/>',
        '<g font-family="sans-serif" font-size="15" fill="#1e293b">',
        '<text x="22" y="29" font-size="19" font-weight="bold">Последний проход продления при создании объектов, с</text>',
        '<text x="22" y="52">Период запуска 3 с · срок аренды 9 с</text>',
    ]
    for y, color in [(0, "#64748b"), (3, "#be7200"), (6, "#cbd5e1"), (9, "#b91c1c")]:
        svg.append(f'<path d="M58 {py(y)}h650" stroke="{color}" stroke-dasharray="6 3"/>')
        svg.append(f'<text x="32" y="{py(y) + 5}">{y}</text>')
    for x in range(0, width + 1, 10000):
        svg.append(f'<text x="{px(x)}" y="289" text-anchor="middle">{x // 1000}</text>')
    coords = " ".join(f"{px(x):.1f},{py(y):.1f}" for x, y in points)
    svg.append(f'<polyline points="{coords}" fill="none" stroke="#04796c" stroke-width="2.5"/>')
    svg.append(
        '<text x="382" y="317" text-anchor="middle">Сохранено объектов, тыс.</text></g></svg>'
    )
    output.write_text("\n".join(svg) + "\n")


if __name__ == "__main__":
    for file in map(Path, sys.argv[1:]):
        series = list(summarize(file))
        creating = [r for r in series if r["free"] is not None]
        if creating:
            page_rates(creating)
            plot(file.with_suffix(".svg"), creating)
        with file.with_suffix(".csv").open("w") as out:
            writer = csv.DictWriter(out, fieldnames=series[0], lineterminator="\n")
            writer.writeheader()
            writer.writerows(series)
        print(file, series[-1])
