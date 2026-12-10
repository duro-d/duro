"""Draw the reservation timeline from a verified run.py trace."""
import argparse
import json
from collections import Counter
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("trace", type=Path)
    parser.add_argument("--out", type=Path, default=Path(__file__).with_name("reservations.png"))
    args = parser.parse_args()
    with args.trace.open() as stream:
        phases = sorted((r for line in stream if (r := json.loads(line))["Profile"] == "paired-capacity"),
                        key=lambda r: (r["BaseMS"], r["Limit"]))
    if [(r["BaseMS"], r["Limit"]) for r in phases] != [(50, 8), (50, 16), (80, 8), (80, 16)]:
        parser.error("missing paired runs for 50/80 ms and 8/16 slots")

    fig = plt.figure(figsize=(12, 5.2), facecolor="white")
    ax = fig.add_axes([.235, .17, .564, .62])
    ax.set(xlim=(0, 4.55), ylim=(-.55, 3.65), xticks=range(5), yticks=[])
    ax.set_xlabel("Секунды от старта группы", labelpad=8)
    ax.spines[:].set_visible(False)
    ax.tick_params(length=0, colors="#526070", labelsize=11)
    ax.grid(axis="x", color="#e3e7ec")
    ax.axvline(.95, color="#98a1ac", lw=1.3, ls="--")
    ax.text(.95, 3.57, "950 мс", ha="center", color="#495569", fontsize=10)
    fig.text(.04, .91, "Когда четыре Create получают резервы", fontsize=24, weight="bold", color="#192b3a")
    fig.text(.04, .84, "100 исполнителей  ·  4 одновременных запроса  ·  модельные часы Go synctest",
             fontsize=13, color="#425367")
    transform = ax.get_yaxis_transform()
    for x, label in [(-.345, "Задержка RPC"), (1.09, "RPC всего"), (1.245, "Пик RPC")]:
        ax.text(x, 3.57, label, transform=transform, ha="left" if x < 0 else "center",
                color="#526070", fontsize=10)

    for y, row in zip(range(3, -1, -1), phases):
        if row["Clock"] != "model" or row["Nodes"] != 100 or len(row["Ops"]) != 4:
            parser.error("expected four callers in a 100-worker model-clock run")
        if any(op["Status"] != "OK" or op["StartUS"] != 0 for op in row["Ops"]):
            parser.error("expected successful simultaneous creates")
        ends = Counter(op["EndUS"] / 1e6 for op in row["Ops"])
        limit = row["Limit"]
        color = "#246592" if limit == 8 else "#ac521c"
        mode = "штатный лимит 8" if limit == 8 else "опыт, лимит 16"
        ax.text(-.345, y, f"{row['BaseMS']} мс", transform=transform, va="center", weight="bold", fontsize=13)
        ax.text(-.24, y, mode, transform=transform, va="center", color=color, fontsize=11)
        ax.hlines(y, 0, max(ends), color=color, linewidth=2)
        for end, count in sorted(ends.items()):
            ax.plot(end, y, "o", ms=8, color=color)
            label = f"{end:.2f}".replace(".", ",") + (f" ×{count}" if count > 1 else "")
            ax.annotate(label, (end, y), xytext=(0, 8), textcoords="offset points", ha="center", fontsize=11)
        for x, value in [(1.09, len(row["RPCs"])), (1.245, row["Peak"])]:
            ax.text(x, y, str(value), transform=transform, ha="center", va="center", fontsize=15, color=color)
    fig.text(.04, .04, "Точка — возврат резерва. ×4 — четыре резерва одновременно. "
             "Через 950 мс с начала обхода следующий запрос повторяет опрос.", fontsize=10, color="#425367")
    fig.savefig(args.out, dpi=160)
    plt.close(fig)


if __name__ == "__main__":
    main()
