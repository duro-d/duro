"""Render lookup counts for the initial 80/20 trace from cases.csv."""
import argparse
import csv
from collections import defaultdict
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.ticker import FuncFormatter

HERE = Path(__file__).resolve().parent
REPLICAS = (1, 2, 4, 8)
SEEDS = {19, 37, 71}
POLICIES = {
    "local-total": ("LRU, всего 128", "#ad481e", "o", "-"),
    "local-each": ("LRU, по 128 на шлюз", "#2666a1", "s", "--"),
    "hybrid": ("L1, всего 64 + Redis, 64", "#7458a2", "D", "-."),
    "redis": ("Общий Redis, 128", "#107568", "^", ":"),
}


def number(n):
    return f"{n:,.0f}".replace(",", " ")


def load(path):
    groups = defaultdict(list)
    with path.open(newline="") as stream:
        for row in csv.DictReader(stream):
            if row["workload"] == "80-20" and row["phase"] == "initial" and row["mode"] in POLICIES:
                groups[row["mode"], int(row["replicas"])].append(row)
    result = {}
    for mode in POLICIES:
        for replicas in REPLICAS:
            rows = groups[mode, replicas]
            if len(rows) != len(SEEDS) or {int(r["seed"]) for r in rows} != SEEDS:
                raise ValueError(f"incomplete or duplicate rows for {mode}, {replicas} replicas")
            if any(int(r["accepted"]) != 1024 or int(r["invokes"]) != 1024 or int(r["redis_failed"]) for r in rows):
                raise ValueError(f"unexpected workload or failed Redis request for {mode}, {replicas} replicas")
            result[mode, replicas] = {k: sum(int(r[k]) for r in rows) for k in ("catalog_reads", "redis_get", "redis_fill")}
    return result


def plot(data, out):
    ink, muted, grid = "#182734", "#455965", "#dde5e8"
    plt.rcParams.update({"font.family": "DejaVu Sans", "font.size": 13, "text.color": ink,
                         "axes.labelcolor": muted, "xtick.color": muted, "ytick.color": muted})
    fig, (left, right) = plt.subplots(1, 2, figsize=(16, 8), gridspec_kw={"width_ratios": [1.25, 1]})
    fig.subplots_adjust(left=.085, right=.965, bottom=.32, top=.72, wspace=.28)
    fig.text(.055, .92, "Как число шлюзов меняет нагрузку на каталог маршрутов", fontsize=25, weight="bold")
    fig.text(.055, .855, "Пустые кеши на старте  ·  3 072 последовательных вызова  ·  80% обращений к 20% объектов",
             fontsize=15, color=muted)
    left.set_title("Чтения GetOwner в модели", fontsize=18, weight="bold", loc="left", pad=15)
    handles = []
    for mode, (name, color, marker, style) in POLICIES.items():
        counts = [data[mode, n]["catalog_reads"] for n in REPLICAS]
        line, = left.plot(range(len(REPLICAS)), counts, label=name, color=color, marker=marker,
                          linestyle=style, lw=2.7, ms=7, markerfacecolor="white", markeredgewidth=1.6)
        handles.append(line)
        left.annotate(number(counts[-1]), (3, counts[-1]), xytext=(10, 0), textcoords="offset points",
                      va="center", color=color, fontsize=12, weight="bold")
    left.set_xticks(range(len(REPLICAS)), REPLICAS)
    left.set_xlim(-.12, 3.48)
    left.set_ylim(0, 3200)
    left.set_yticks(range(0, 3001, 500))
    left.set_xlabel("Число шлюзов", labelpad=9)
    left.legend(handles=handles, loc="upper left", bbox_to_anchor=(-.01, -.25), ncol=2,
                frameon=False, handlelength=2.8, columnspacing=1.4, fontsize=12)
    left.yaxis.set_major_formatter(FuncFormatter(lambda n, _: number(n)))
    left.grid(axis="y", color=grid)

    right.set_title("Обращения к Redis при 8 шлюзах", fontsize=18, weight="bold", loc="left", pad=15)
    right.set_ylim(-.35, 1.65)
    right.set_xlim(0, 5200)
    right.set_xticks((0, 1000, 2000, 3000, 4000, 5000))
    right.xaxis.set_major_formatter(FuncFormatter(lambda n, _: number(n)))
    right.set_yticks([])
    right.grid(axis="x", color=grid)
    right.set_xlabel("Число обращений", labelpad=9)
    for mode, label, y in (("redis", "Общий Redis", 1.05), ("hybrid", "L1 + Redis", .15)):
        counts = data[mode, 8]
        right.text(0, y + .24, label, fontsize=13, weight="bold")
        start = 0
        for key, name, color in (("redis_get", "Поиск", "#21645b"), ("redis_fill", "Заполнение", "#a6cebf")):
            count = counts[key]
            right.barh(y, count, left=start, height=.32, color=color, label=name if mode == "redis" else None)
            right.text(start + count / 2, y, number(count), va="center", ha="center",
                       color="white" if key == "redis_get" else ink, weight="bold")
            start += count
    right.legend(loc="upper left", bbox_to_anchor=(-.015, -.25), ncol=2, frameon=False, fontsize=12)
    for axis in (left, right):
        axis.set_axisbelow(True)
        axis.spines[["top", "right", "left"]].set_visible(False)
        axis.spines["bottom"].set_color("#afbfc5")
        axis.tick_params(length=0, pad=6)
    fig.text(.055, .065, "Суммы по трём seed (19, 37, 71). Ёмкость кеша указана в записях. "
             "Модель вызывает Redis 8.4.0. Задержку не измеряли.", fontsize=12, color=muted)
    fig.savefig(out, dpi=145)
    plt.close(fig)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data", type=Path, default=HERE / "results/cases.csv")
    parser.add_argument("--out", type=Path, default=HERE / "lookups.png")
    args = parser.parse_args()
    plot(load(args.data), args.out)
