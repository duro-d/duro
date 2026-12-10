"""Render the pool-size comparison from summary.csv."""

import argparse
import csv
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.ticker import FixedLocator, FuncFormatter


ROOT = Path(__file__).resolve().parent
SERIES = {"modulo": ("Modulo", "#bd471c", "s", "--"), "hrw": ("HRW", "#235d92", "o", "-"),
          "ring128": ("Кольцо · 128 токенов", "#267966", "^", "-.")}


def number(x, places=1):
    return f"{x:.{places}f}".replace(".", ",")


def prepare(fig, axes, ns, title, caption):
    fig.text(.055, .92, title, fontsize=27, weight="bold")
    fig.text(.055, .855, caption, fontsize=15, color="#475665")
    for ax in axes:
        ax.set_xticks(range(len(ns)), ns)
        ax.set_xlabel("Исполнителей в пуле", labelpad=9)
        ax.grid(axis="y", color="#dde3e8", zorder=0)
        ax.set_axisbelow(True)
        ax.spines[["top", "right", "left"]].set_visible(False)
        ax.spines["bottom"].set_color("#adb7c0")
        ax.tick_params(length=0, pad=5, labelsize=12)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data", type=Path, default=ROOT/"summary.csv")
    parser.add_argument("--out", type=Path, default=ROOT)
    args = parser.parse_args()
    with args.data.open() as stream:
        rows = list(csv.DictReader(stream))
    ns = sorted({int(row["nodes"]) for row in rows})
    xs = list(range(len(ns)))
    plt.rcParams.update({"font.family": "DejaVu Sans", "font.size": 14, "text.color": "#17212b",
                         "axes.labelcolor": "#25333e", "xtick.color": "#334653", "ytick.color": "#334653"})

    def line(ax, algo, size, key, band=False, scale=1):
        label, color, marker, style = SERIES[algo]
        group = sorted((r for r in rows if r["algorithm"] == algo and int(r["objects"]) == size),
                       key=lambda r: int(r["nodes"]))
        def values(statistic):
            return [float(r[key+"_"+statistic])*scale for r in group]
        if band:
            ax.fill_between(xs, values("min"), values("max"), color=color, alpha=.10, linewidth=0)
        ax.plot(xs, values("median"), lw=2.2, marker=marker, markersize=6.5,
                markerfacecolor="white", markeredgewidth=1.5, color=color, label=label, linestyle=style)

    fig, axes = plt.subplots(1, 3, figsize=(16, 8), sharey=True)
    fig.subplots_adjust(left=.085, right=.97, top=.70, bottom=.22, wspace=.10)
    prepare(fig, axes, ns, "Как число объектов меняет неравномерность размещения",
            "Линия — медиана пяти наборов ключей и узлов. Заливка показывает разброс от минимума до максимума.")
    for ax, size in zip(axes, (1000, 10000, 100000)):
        for algo in SERIES:
            line(ax, algo, size, "max_mean", True)
        ax.set_title(f"{size:,} объектов".replace(",", " "), fontsize=19, loc="left", fontweight="bold", pad=12)
        ax.yaxis.set_major_formatter(FuncFormatter(lambda x, _: number(x)))
    axes[0].set_ylabel("Максимум / среднее число ключей", labelpad=10)
    handles, labels = axes[0].get_legend_handles_labels()
    fig.legend(handles, labels, loc="lower left", bbox_to_anchor=(.05,.05), ncol=3, frameon=False)
    fig.savefig(args.out/"balance.png", dpi=145)
    plt.close(fig)

    fig, axes = plt.subplots(1, 2, figsize=(16, 8.3))
    fig.subplots_adjust(left=.09, right=.96, top=.70, bottom=.25, wspace=.22)
    prepare(fig, axes, ns, "Смена состава и стоимость выбора исполнителя",
            "Слева — добавление одного узла к пулу и 100 000 ключей на набор. Справа — выбор по готовому снимку в Go.")
    axes[0].plot(xs, [100/(n+1) for n in ns], color="#343e48", linestyle=":", lw=2.5,
                 label="Равная доля нового узла")
    for algo in SERIES:
        line(axes[0], algo, 100000, "remap_fraction", scale=100)
        line(axes[1], algo, 100000, "lookup_ns", True)
    axes[0].set_title("Назначения, изменившиеся при N → N+1", fontsize=17, loc="left", weight="bold", pad=12)
    axes[0].set_ylabel("Доля ключей, %")
    axes[0].set_ylim(-3,105)
    axes[1].set_title("Время выбора на одном потоке Go", fontsize=17, loc="left", weight="bold", pad=12)
    axes[1].set_ylabel("нс/выбор · логарифмическая шкала", labelpad=8)
    axes[1].set_yscale("log")
    axes[1].yaxis.set_major_locator(FixedLocator([50,100,200,500,1000,2000,5000,10000]))
    axes[1].yaxis.set_major_formatter(FuncFormatter(lambda x,_: f"{x:,.0f}".replace(",", " ")))
    handles, labels = axes[0].get_legend_handles_labels()
    fig.legend(handles, labels, loc="lower left", bbox_to_anchor=(.045,.075), ncol=4, frameon=False)
    fig.text(.055,.042, "Медианы по пяти наборам для размещения и шести замерам для времени. Заливка справа — минимум и максимум.",
             color="#475665", fontsize=13)
    fig.savefig(args.out/"cost-remap.png", dpi=145)
    plt.close(fig)


if __name__ == "__main__":
    main()
