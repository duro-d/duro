"""Client completion times in one trial, relative to the router's etcd disconnection."""

import argparse
import gzip
import json
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.lines import Line2D


def main(source, trial, target):
    if target.exists():
        raise FileExistsError(target)
    config = json.loads(source.with_name("environment.json").read_text())
    with gzip.open(source, "rt") as stream:
        events = [row for line in stream if (row := json.loads(line))["run"] == trial]
    cut = next(e for e in events if e["kind"] == "cut")
    old, origin = cut["old"], cut["t"]
    ready = (
        next(
            e["samples"][1 - old]["end"]
            for e in events
            if e["kind"] == "roles"
            and e["t"] >= origin
            and e["samples"][1 - old]["gauge"] == 1
            and e["samples"][1 - old]["register_ok"] > 0
        )
        - origin
    )
    reopen = next(e["t"] for e in events if e["kind"] == "reconnect") - origin
    colors = {200: "#185f65", 503: "#b4382c"}
    markers = {200: "o", 503: "x"}
    fig, ax = plt.subplots(figsize=(10.5, 4.5))
    ax.axvspan(0, reopen, color="#f4f1ea", zorder=0)
    for t, label in ((0, "Связь закрыта"), (ready, "Новая роль видна"), (reopen, "Связь открыта")):
        ax.axvline(t, color="#595753", linewidth=1, linestyle="--", zorder=1)
        ax.text(t + 0.12, 3.55, label, fontsize=9, color="#443f3a")
    calls = [
        e for e in events if e["kind"] == "api" and e["phase"] in ("stable", "during", "after", "rejoined")
    ]
    for y, (router, op) in enumerate(
        ((1 - old, "invoke"), (old, "invoke"), (1 - old, "create"), (old, "create"))
    ):
        for status, color in colors.items():
            times = [
                e["t"] - origin
                for e in calls
                if (e["router"], e["op"], e["status"]) == (router, op, status)
            ]
            ax.scatter(
                times,
                [y] * len(times),
                marker=markers[status],
                color=color,
                s=24 if status == 503 else 11,
                zorder=3,
            )
    ax.set_yticks(range(4), ["invoke · второй", "invoke · прежний", "create · второй", "create · прежний"])
    ax.set_ylim(-0.48, 3.95)
    ax.set_xlabel("Секунды от отключения прежнего контроллера")
    ax.grid(axis="x", color="#dedbd6", alpha=0.55)
    ax.spines[["top", "right", "left"]].set_visible(False)
    ax.tick_params(axis="both", length=0, pad=5)
    fig.subplots_adjust(left=0.18, right=0.985, bottom=0.22, top=0.80)
    fig.text(0.18, 0.93, "Ответы двух gateway при потере связи с etcd", size=16, weight="bold")
    fig.text(
        0.18,
        0.86,
        f"{trial}  ·  аренда объекта {config['assignment_ttl_s']} с  ·  бюджет gateway {config['budget_ms']} мс",
        size=10,
    )
    legend = [
        Line2D([], [], color=colors[s], marker=markers[s], linestyle="None", label=f"HTTP {s}")
        for s in colors
    ]
    fig.legend(handles=legend, loc="lower left", bbox_to_anchor=(0.17, -0.01), ncol=2, frameon=False)
    fig.text(0.49, 0.042, "Точки отмечают момент ответа, роль — момент наблюдения.", size=9)
    fig.savefig(target, dpi=160)
    plt.close(fig)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", type=Path)
    parser.add_argument("target", type=Path)
    parser.add_argument("--trial", default="fault-1")
    args = parser.parse_args()
    main(args.source, args.trial, args.target)
