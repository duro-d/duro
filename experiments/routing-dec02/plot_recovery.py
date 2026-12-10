"""Plot paired controller and worker recovery observations from failover.json."""

import argparse
import json
from pathlib import Path
from statistics import median

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.lines import Line2D
from matplotlib.ticker import FuncFormatter, MaxNLocator


ROOT = Path(__file__).resolve().parent
COLORS = {"hrw": "#174d83", "load": "#c74822"}


def number(x, places):
    return f"{x:.{places}f}".replace(".", ",")


def plot(data, output):
    pairs = {}
    for row in data["runs"]:
        if row["exit"] != 0:
            raise ValueError(f"Failed run: {row['policy']} seed {row['seed']}")
        pair = pairs.setdefault(row["seed"], {})
        if row["policy"] in pair:
            raise ValueError("Duplicate seed/policy")
        pair[row["policy"]] = row
    if not pairs or any(set(pair) != {"hrw", "load"} for pair in pairs.values()):
        raise ValueError("Each seed needs one observation per policy")
    seeds = sorted(pairs)
    plt.rcParams.update({"font.family": "DejaVu Sans", "font.size": 14,
                         "text.color": "#17212b", "axes.labelcolor": "#17212b",
                         "xtick.color": "#424d58", "ytick.color": "#424d58"})
    fig, axes = plt.subplots(1, 2, figsize=(15.4, 8.6), sharey=True)
    fig.subplots_adjust(left=.085, right=.96, top=.75, bottom=.26, wspace=.12)
    fig.text(.05, .91, "Восстановление маршрутизации", fontsize=30, fontweight="bold")
    fig.text(.05, .855, f"{len(seeds)} запусков на политику. В каждой строке один и тот же seed.",
             color="#424d58", fontsize=16)
    legend = [Line2D([], [], marker=marker, markersize=10, linestyle="", color=COLORS[policy],
                     label=policy.upper() if policy == "hrw" else "Load")
              for policy, marker in (("hrw", "o"), ("load", "D"))]
    fig.legend(handles=legend, bbox_to_anchor=(.965, .955), loc="upper right",
               ncol=2, frameon=False, handletextpad=.1, columnspacing=.7, fontsize=15)
    panels = [
        ("election_s", "Остановка лидера → новый контроллер"),
        ("owner_recovery_s", "Отказ владельца → успешное списание"),
    ]
    for axis, (key, title) in zip(axes, panels):
        hrs = [pairs[s]["hrw"][key] for s in seeds]
        loads = [pairs[s]["load"][key] for s in seeds]
        # A small offset keeps both policies visible when their times coincide.
        for i, (h, l) in enumerate(zip(hrs, loads)):
            axis.plot([h, l], [i-.11, i+.11], lw=1.5, color="#a6b0ba", zorder=1)
        axis.scatter(hrs, [i-.11 for i in range(len(seeds))], s=70, color=COLORS["hrw"], zorder=2)
        axis.scatter(loads, [i+.11 for i in range(len(seeds))], s=62, marker="D", color=COLORS["load"], zorder=2)
        axis.set_title(title, fontsize=17, loc="left", fontweight="bold", pad=15)
        axis.set_xlabel("Время после отказа, с", labelpad=8)
        axis.xaxis.set_major_locator(MaxNLocator(nbins=5, steps=[1, 2, 2.5, 5, 10]))
        axis.xaxis.set_major_formatter(FuncFormatter(lambda x, _: number(x, 2).rstrip("0").rstrip(",")))
        axis.margins(x=.09)
        axis.grid(axis="x", color="#dce2e7", linewidth=.9)
        axis.set_axisbelow(True)
        for side in ("left", "right", "top"):
            axis.spines[side].set_visible(False)
        axis.spines["bottom"].set_color("#afb9c2")
        axis.tick_params(axis="both", length=0, pad=6)
        axis.set_yticks(range(len(seeds)), [str(s) for s in seeds])
        axis.set_ylim(len(seeds)-.48, -.48)
        axis.text(0, -.26, f"Медиана   HRW {number(median(hrs), 2)} с     Load {number(median(loads), 2)} с",
                  transform=axis.transAxes, fontsize=15, fontweight="bold")
    axes[0].set_ylabel("Seed", labelpad=12)
    fig.text(.05, .045, "Стенд: два маршрутизатора и один etcd. Исполнители и сервис состояния — заглушки в памяти.",
             fontsize=14, color="#424d58")
    fig.savefig(output, dpi=150, facecolor="white")
    plt.close(fig)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", type=Path, default=ROOT / "results/failover.json")
    parser.add_argument("--output", type=Path, default=ROOT / "results/recovery.png")
    args = parser.parse_args()
    plot(json.loads(args.input.read_text()), args.output)
