"""Plot client-scale cases from the standard gateway screen and confirmation series."""

import argparse
import csv
import json
from collections import defaultdict
from pathlib import Path
from statistics import median

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.lines import Line2D
from matplotlib.ticker import FixedLocator, FuncFormatter


BLUE = "#17638d"
GREEN = "#197068"
RED = "#b54038"
ORANGE = "#976212"
GRAY = "#55616b"
MARKERS = ("o", "D", "s", "^", "v", "P", "X", "h")


def short(x, pos=None):
    if x >= 1e6:
        return f"{x/1e6:g} млн"
    if x >= 1e3:
        return f"{x/1e3:g} тыс."
    return f"{x:g}"


def series(row):
    return row["series"], row["instrument"], float(row["duration_s"])


def draw(ax, rows, values, markers, color, xvalue=lambda r: int(r["clients"]), group_key=series):
    # Join medians within each instrument, stage and duration. Whiskers cover repeated runs.
    grouped = defaultdict(lambda: defaultdict(list))
    for row in rows:
        value = values(row)
        if value is not None:
            grouped[group_key(row)][xvalue(row)].append(value)
    for group, points in sorted(grouped.items()):
        xs = sorted(points)
        ys = [median(points[x]) for x in xs]
        lower = [y - min(points[x]) for x, y in zip(xs, ys)]
        upper = [max(points[x]) - y for x, y in zip(xs, ys)]
        ax.errorbar(xs, ys, yerr=(lower, upper), fmt=markers[group] + "-", color=color,
                    capsize=3, linewidth=1.15, markersize=5.5, markerfacecolor="white", zorder=3)


def legend(fig, groups, signals):
    styles = [Line2D([], [], linestyle="none", marker=marker, markersize=6,
                     markerfacecolor="white", markeredgecolor=GRAY,
                     label=f"{stage} {instrument} · {seconds:g} с")
              for (stage, instrument, seconds), marker in groups.items()]
    measures = [Line2D([], [], color=color, label=label, linewidth=2, linestyle=line)
                for label, color, line in signals]
    fig.legend(handles=measures + styles, loc="upper left", bbox_to_anchor=(.07, .90),
               frameon=False, ncol=3, fontsize=9, columnspacing=2)


def setup(ax, ticks):
    ax.set_xscale("log")
    ax.set_xlim(min(ticks) / 1.15, max(ticks) * 1.15)
    ax.xaxis.set_major_locator(FixedLocator(ticks))
    ax.xaxis.set_major_formatter(FuncFormatter(short))
    ax.minorticks_off()
    ax.grid(axis="y", color="#dce1e4", linewidth=.7)
    ax.spines[["top", "right"]].set_visible(False)
    ax.tick_params(length=3, labelsize=9)


def optional(row, name):
    return float(row[name]) if row[name] else None


def closed(rows, markers, dest):
    fig, axes = plt.subplots(2, 2, figsize=(12, 8), sharex=True, sharey="row")
    fig.subplots_adjust(left=.085, right=.97, top=.76, bottom=.14, wspace=.12, hspace=.16)
    fig.suptitle("Запросы с ожиданием ответа", x=.073, y=.98, ha="left", fontsize=20)
    fig.text(.075, .922, "Один gateway, 256 слотов допуска. Каждый клиент ждёт ответ перед следующим вызовом.", fontsize=11)
    legend(fig, markers, [("Успехи внутри окна", BLUE, "-"), ("p99 всех ответов", GRAY, "-"),
                          ("p99 успешных ответов", GREEN, "-")])
    ticks = sorted({int(row["clients"]) for row in rows})
    for col, (profile, title) in enumerate((("hot", "Один объект"), ("spread", "32 объекта"))):
        subset = [r for r in rows if r["profile"] == profile]
        top, bottom = axes[:, col]
        top.set_title(title, fontsize=13, loc="left")
        for ax in (top, bottom):
            setup(ax, ticks)
        draw(top, subset, lambda r: float(r["goodput_rps"]) / 1000, markers, BLUE)
        draw(bottom, subset, lambda r: optional(r, "p99_ms"), markers, GRAY)
        draw(bottom, subset, lambda r: optional(r, "success_p99_ms"), markers, GREEN)
        bottom.set_xlabel("Параллельных отправителей в одном процессе")
    for ax in axes[:, 0]:
        ax.set_ylim(bottom=0)
    axes[0, 0].set_ylabel("Тысяч успехов/с")
    axes[1, 0].set_ylabel("p99 попытки, мс")
    fig.text(.075, .042, "Точка — медиана прогонов, вертикальный отрезок — минимум и максимум. "
             "Задержка включает ответы после закрытия окна.", fontsize=10)
    fig.savefig(dest / "closed.png", dpi=150)
    plt.close(fig)


def open_loop(rows, markers, dest):
    fig, (top, bottom) = plt.subplots(2, 1, figsize=(12, 8.5), sharex=True)
    fig.subplots_adjust(left=.085, right=.97, top=.75, bottom=.14, hspace=.17)
    fig.suptitle("Расписание вызовов для 32 объектов", x=.073, y=.98, ha="left", fontsize=20)
    fig.text(.075, .925, "Каждый логический клиент планирует вызов раз в 10 секунд. "
             "На генераторе до 1 024 одновременных попыток.", fontsize=11)
    legend(fig, markers, [("Предложено", GRAY, "--"), ("Успехи внутри окна", BLUE, "-"),
                          ("Ответ OVERLOADED", RED, "-"), ("Пропущено генератором", ORANGE, "-")])
    ticks = (1000, 10000, 100000, 300000, 1000000)
    for ax in (top, bottom):
        setup(ax, ticks)
    xs = sorted({int(row["clients"]) for row in rows})
    top.plot(xs, [x / 10_000 for x in xs], "--", linewidth=1.4, color=GRAY)
    draw(top, rows, lambda r: float(r["goodput_rps"]) / 1000, markers, BLUE)
    draw(bottom, rows, lambda r: 100 * int(r["ok_in_window"]) / int(r["scheduled"]), markers, BLUE)
    draw(bottom, rows, lambda r: 100 * json.loads(r["gateway_responses"]).get("OVERLOADED", 0)
         / int(r["scheduled"]), markers, RED)
    draw(bottom, rows, lambda r: 100 * float(r["drop_fraction"]), markers, ORANGE)
    top.set_ylim(bottom=0)
    bottom.set_ylim(-3, 104)
    top.set_ylabel("Тысяч запросов/с")
    bottom.set_ylabel("Доля запланированных вызовов, %")
    bottom.set_xlabel("Конечных логических источников по расписанию")
    fig.text(.075, .06, "Точка — медиана прогонов, вертикальный отрезок — минимум и максимум. "
             "Ответы OVERLOADED учтены до конца обработки.", fontsize=10)
    fig.savefig(dest / "open.png", dpi=150)
    plt.close(fig)


def service_groups(rows, dest):
    fig, (top, share, latency, tcp) = plt.subplots(4, 1, figsize=(12, 12), sharex=True)
    fig.subplots_adjust(left=.085, right=.97, top=.8, bottom=.11, hspace=.19)
    fig.suptitle("Один шлюз Duro и несколько сервисов-клиентов", x=.073, y=.98, ha="left", fontsize=20)
    fig.text(.075, .925, "Миллион логических источников, 32 объекта. Каждый процесс держит свой HTTP-пул. "
             "Общий лимит — 1 024 попытки.", fontsize=11)
    colors = {1: BLUE, 4: GREEN, 16: ORANGE}

    def condition(r):
        return r["series"], float(r["duration_s"]), float(r["max_lag_ms"])

    settings = sorted({condition(r) for r in rows})
    if len(settings) > len(MARKERS):
        raise ValueError("too many service group configurations for plot markers")
    markers = dict(zip(settings, MARKERS))
    handles, statuses, stages = [], [], []
    for k in sorted({int(r["service_count"]) for r in rows}):
        color = colors[k]
        subset = [r for r in rows if int(r["service_count"]) == k and not r["check_errors"]]
        failed = [r for r in rows if int(r["service_count"]) == k and r["measurement_audit_status"] == "failed"]
        handles.append(Line2D([], [], color=color, label=f"Сервисов {k}"))
        for ax, value in ((top, lambda r: float(r["goodput_rps"]) / 1000),
                          (share, lambda r: 100 * float(r["ok_fraction_scheduled"])),
                          (latency, lambda r: optional(r, "success_p99_ms")),
                          (tcp, lambda r: optional(r, "peak_tcp_connections"))):
            draw(ax, subset, value, markers, color, xvalue=lambda r: float(r["target_rps"]), group_key=condition)
            for r in failed:
                ax.scatter(float(r["target_rps"]), value(r), marker="x", s=65, color=RED, zorder=5)
        if failed:
            statuses.append(Line2D([], [], marker="x", linestyle="none", color=RED,
                                   label=f"Расхождение списаний при K = {k}"))
    for (stage, duration, max_lag), marker in markers.items():
        name = "Матрица" if stage == "services" else "Уточнение"
        stages.append(Line2D([], [], linestyle="none", marker=marker, markerfacecolor="white", color=GRAY,
                             label=f"{name} · окно {duration:g} с · допуск {max_lag:g} мс"))
    fig.legend(handles=handles + statuses, loc="upper left", bbox_to_anchor=(.07, .907),
               ncol=4, frameon=False, fontsize=9)
    fig.legend(handles=stages, loc="upper left", bbox_to_anchor=(.07, .874),
               ncol=3, frameon=False, fontsize=9)
    xs = sorted({float(r["target_rps"]) for r in rows})
    top.plot(xs, [x/1000 for x in xs], "--", color=GRAY, linewidth=1)
    for ax in (top, share, latency, tcp):
        setup(ax, (10_000, 20_000, 30_000, 40_000, 60_000, 80_000))
        ax.xaxis.set_major_formatter(FuncFormatter(lambda x, _: f"{x / 1000:g}".replace(".", ",")))
        ax.set_ylim(bottom=0)
    share.axhline(99, color=GRAY, linewidth=1, linestyle="--")
    share.set_ylim(-3, 105)
    top.set_ylabel("Тысяч успехов/с внутри окна")
    share.set_ylabel("Успехи после обработки,\n% запланированных")
    latency.set_ylabel("p99 успешных попыток, мс")
    tcp.set_ylabel("Сумма пиков TCP-соединений")
    tcp.set_xlabel("Суммарная заданная интенсивность, тыс. запросов/с")
    fig.text(.075, .053, "Пунктир — заданный поток и порог 99% подтверждений. Точка — медиана, отрезок — диапазон. "
             "p99 включает успехи после окна.", fontsize=10)
    fig.text(.075, .031, "Пики TCP у процессов могут приходиться на разное время. Их сумма даёт верхнюю границу "
             "числа одновременно открытых соединений.", fontsize=10)
    fig.savefig(dest / "services.png", dpi=150)
    plt.close(fig)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("cases", type=Path)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    with args.cases.open(encoding="utf-8", newline="") as file:
        data = [r for r in csv.DictReader(file) if int(r["cap"]) == 1024]
    baseline = [r for r in data if not r["check_errors"] and r["series"] in ("screen", "confirm", "closed-v2") and r["service_group"] == "False"
                and float(r["max_lag_ms"]) == 20]
    args.out.mkdir(parents=True, exist_ok=True)
    for mode, render in (("closed", closed), ("open", open_loop)):
        rows = [r for r in baseline if r["mode"] == mode and (mode == "closed" or
                (r["profile"] == "spread" and int(r["objects"]) == 32 and float(r["period_s"]) == 10))]
        if not rows:
            parser.error(f"missing standard {mode} screen or confirmation series")
        keys = sorted({series(row) for row in rows})
        if len(keys) > len(MARKERS):
            parser.error("too many series for the available plot markers")
        render(rows, dict(zip(keys, MARKERS)), args.out)
    services = [r for r in data if (not r["check_errors"] or r["measurement_audit_status"] == "failed") and
                r["service_group"] == "True" and r["mode"] == "open" and
                r["profile"] == "spread" and int(r["objects"]) == 32 and int(r["clients"]) == 1_000_000 and
                int(r["service_count"]) in (1, 4, 16) and r["series"] in ("services", "service_detail")]
    if services:
        service_groups(services, args.out)


if __name__ == "__main__":
    main()
