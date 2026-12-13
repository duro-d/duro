#!/usr/bin/env python3
"""Verify the stored traces independently and reproduce the report tables."""

import argparse
from collections import defaultdict
import json
from math import ceil
from pathlib import Path


def percentile(values, p):
    values = sorted(values)
    return values[ceil(len(values) * p / 100) - 1] / 1000


def keys(seed, count):
    state = seed
    for _ in range(count):
        state ^= (state << 13) & 0xFFFFFFFF
        state ^= state >> 17
        state ^= (state << 5) & 0xFFFFFFFF
        yield state


def check(row):
    name = row["name"]
    assert row["count"] == len(row["after"]) == len(row["before"]) == 64
    assert row["columns"] == ["object", "read", "lag_us", "latency_us", "remaining", "waiting"]
    samples = row["samples"]
    assert len(samples) == row["rate"] * 4
    assert sum(row["before"]) == 10000 * 64 - 160
    assert row["iterations"] == (0 if name == "short" else 250000)
    assert row["rate"] == (800 if name == "overload" else 250)
    assert row["seed"] == 421
    assert row["transport"] in {"duplex", "tcp"}
    assert row["elapsed_us"] >= 4000000 - 1000000 // row["rate"]
    assert row["busy_us"] <= 4 * row["elapsed_us"]
    assert all(row[field] >= 0 for field in ("queue_s", "js_s", "commit_s", "cpu_s", "rss_bytes"))
    # Reconstruct the warmup independently. Check every initial balance.
    initial = [10000] * 64
    for i, state in enumerate(keys(row["seed"], 200)):
        if i % 5 != 4:
            initial[state % 64] -= 1
    assert initial == row["before"]
    writes = defaultdict(list)
    rejected = 0
    for i, (state, sample) in enumerate(zip(keys(row["seed"], len(samples)), samples)):
        key, read, lag, latency, left, waiting = sample
        if name == "overload":
            assert key == (1 + state % 63 if i % 20 == 19 else 0)
        else:
            assert key == state % 64
        assert read == int(name != "overload" and i % 5 == 4)
        assert 0 <= lag <= latency and 0 <= waiting <= 1000
        if left == -1:
            assert name == "overload" and key == 0
            rejected += 1
        elif read:
            assert row["after"][key] <= left <= row["before"][key]
        else:
            writes[key].append(left)
    assert rejected == row["overloaded"]
    assert len(writes) == row["replays"]
    for key, (before, after) in enumerate(zip(row["before"], row["after"])):
        assert 0 <= after <= before
        assert sorted(writes[key]) == list(range(after, before))


def describe(row):
    samples = row["samples"]
    ok = [s[3] for s in samples if s[4] >= 0]
    duration = max(4.0, row["elapsed_us"] / 1e6)
    return [
        f'{row["name"]}-{row["run"]}', len(samples), len(ok), row["overloaded"],
        f"{len(ok) / duration:.1f}", *(f"{percentile(ok, p):.2f}" for p in (50, 95, 99)),
        max(s[5] for s in samples), f'{row["busy_us"] / (duration * 4 * 1e4):.1f}',
        f'{row["cpu_s"] / duration:.2f}', f'{row["rss_bytes"] / 2**20:.1f}',
        *(f'{row[k + "_s"]:.3f}' for k in ("js", "commit", "queue")),
    ]


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("directory", type=Path)
    args = parser.parse_args()
    rows = []
    for name in ("short", "compute", "overload"):
        for run in range(1, 2 if name == "overload" else 4):
            path = args.directory / f"{name}-{run}.json"
            row = json.loads(path.read_text())
            assert (row["name"], row["run"]) == (name, run)
            check(row)
            rows.append(row)
    assert len({(r["v8"], r["transport"]) for r in rows}) == 1
    print("| Прогон | Запросы | Успех | Перегрузка | Успех/с | p50 | p95 | p99 | Очередь | Занято, % | CPU | RSS | JS | Запись | Ожидание |")
    print("|" + "---|" * 15)
    for row in rows:
        print("| " + " | ".join(map(str, describe(row))) + " |")
    last = rows[-1]
    others = [s[3] for s in last["samples"] if s[0] != 0]
    print(f'Соседние объекты, {len(others)} вызовов. p99 {percentile(others, 99):.2f} мс.')
    rejects = [s[3] for s in last["samples"] if s[4] < 0]
    assert rejects
    print(f'Перегрузка, {len(rejects)} отказов. p99 {percentile(rejects, 99):.2f} мс.')
    print(f'Время после прекращения потока {max(0, last["elapsed_us"] - 4000000) / 1000:.2f} мс.')
    print(f'Проверенные повторы {sum(r["replays"] for r in rows)}.')
    print(f'Худший p99 отставания генератора {max(percentile((s[2] for s in r["samples"]), 99) for r in rows):.2f} мс.')
    print(f'V8 {last["v8"]}, транспорт {last["transport"]}.')


if __name__ == "__main__":
    main()
