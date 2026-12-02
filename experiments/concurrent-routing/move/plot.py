"""Draw the client-side interval for every HTTP attempt near one admin move."""
import argparse
import csv
import json
from collections import Counter
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt


def plot(folder, output):
    case = json.loads((folder / "case.json").read_text())
    window = case["move"]
    if not window:
        raise ValueError("this case has no admin move")
    start = window["start_ns"]
    duration = (window["end_ns"] - start) / 1e6
    xmin, xmax = -2.0, duration + 2.0
    with (folder / "traffic.csv").open() as source:
        calls = list(csv.DictReader(source))
    lane_ids = sorted({int(x["id"].split("-")[1]) for x in calls}, key=lambda n: (n % 2, n))
    lane_label = {}
    counts = Counter()
    longest = {}
    colors = {"subject": "#176a7d", "neighbor": "#806331"}
    fig, axis = plt.subplots(figsize=(11, 5.4))
    fig.subplots_adjust(left=.18, right=.97, top=.80, bottom=.22)
    axis.axvspan(0, duration, color="#e5eef4", zorder=0)
    for x in (0, duration):
        axis.axvline(x, color="#536d84", linestyle="--", linewidth=1)
    axis.plot([0, duration], [0, 0], color="#354659", linewidth=7, solid_capstyle="butt")
    axis.text(duration / 2, -.34, f"HTTP {window['status']}  ·  {duration:.3f} мс",
              ha="center", color="#27394a", fontsize=10)
    for row in calls:
        lane = int(row["id"].split("-")[1])
        y = lane_ids.index(lane) + 1
        obj = row["object"]
        lane_label[y] = f"{obj}   /   {lane}"
        lo = (int(row["start_ns"]) - start) / 1e6
        hi = (int(row["end_ns"]) - start) / 1e6
        if lo >= xmax or hi <= xmin:
            continue
        status = int(row["status"])
        counts[status] += 1
        color = colors[obj] if status == 200 else "#a32838"
        axis.plot([lo, hi], [y, y], linewidth=9, solid_capstyle="butt", color=color)
        axis.plot(hi, y, marker="|" if status == 200 else "x", color="white",
                  markersize=10, markeredgewidth=1.5)
        width = min(hi, xmax) - max(lo, xmin)
        if lane == lane_ids[0] or lane == lane_ids[len(lane_ids) // 2]:
            if width > longest.get(y, (0,))[0]:
                longest[y] = (width, (min(hi, xmax) + max(lo, xmin)) / 2, row["id"])
    for y, (width, center, label) in longest.items():
        if width > .11 * (xmax - xmin):
            axis.text(center, y, label, fontsize=8, ha="center", va="center", color="white")
    axis.set_xlim(xmin, xmax)
    axis.set_ylim(len(lane_ids) + .6, -.8)
    axis.set_yticks(range(len(lane_ids) + 1), ["/admin/move"] + [lane_label[i] for i in sorted(lane_label)])
    axis.set_xlabel("Время от отправки /admin/move, мс", labelpad=9)
    axis.spines[["top", "left", "right"]].set_visible(False)
    axis.tick_params(axis="y", length=0, pad=10)
    axis.grid(axis="x", color="#dddddd", linewidth=.5)
    axis.set_axisbelow(True)
    fig.text(.045, .94, f"Списания во время переноса квоты  ·  seed {case['seed']}",
             fontsize=18, fontweight="bold", color="#243543")
    fig.text(.045, .875, "Одна строка на клиентский поток. Полоса длится от отправки HTTP до получения ответа.",
             fontsize=11, color="#485b67")
    fig.text(.045, .045, f"В видимом фрагменте HTTP 200 — {counts[200]}, HTTP 503 — {counts[503]}, "
             f"другие исходы — {sum(counts.values()) - counts[200] - counts[503]}. "
             "Штриховые линии ограничивают клиентский запрос переноса.", fontsize=9, color="#485b67")
    fig.savefig(output, dpi=160)
    plt.close(fig)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("case", type=Path)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    plot(args.case, args.out)
