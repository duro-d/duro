#!/usr/bin/env python3
"""Verify the worker-only stress traces (live CSV or archived CSV.gz)."""
import argparse
import csv
import gzip
import json
import sys
from pathlib import Path
from statistics import median

sys.dont_write_bytecode = True
from report import keys, percentile


def samples(root, name):
    path = root / (name + ".csv")
    source = path.open() if path.exists() else gzip.open(str(path) + ".gz", "rt")
    with source:
        for row in csv.reader(source):
            if row[0] in ("index", "elapsed_ms"):
                continue
            yield tuple(map(int, row))


def describe(root):
    first = 0
    confirmed = [[] for _ in range(64)]
    seconds = []
    for phase in ("baseline", "overload", "recovery"):
        overload = phase == "overload"
        rate = 800 if overload else 150
        rows = list(samples(root, phase))
        assert rows and len(rows) % rate == 0
        seconds.append(len(rows) // rate)
        ok, errors, peers, delayed = [], [], [], []
        end = 0
        for i, (state, row) in enumerate(zip(keys(421, len(rows)), rows)):
            index, obj, lag, elapsed, left, check = row
            assert index == first + i and 0 <= lag <= elapsed
            expected = (1 + state % 63 if i % 20 == 19 else 0) if overload else state % 64
            assert obj == expected
            if left < 0:
                assert overload and obj == 0 and left == -1 and check == 0
                errors.append(elapsed)
            else:
                ok.append(elapsed)
                confirmed[obj].append(left)
                if obj:
                    peers.append(elapsed)
            delayed.append(lag)
            end = max(end, i * 1_000_000 // rate + elapsed)
        first += len(rows)
        if overload:
            assert errors and len(peers) == len(rows) // 20
        drain = max(0, end - seconds[-1] * 1_000_000) / 1000
        actual = len(ok) / max(seconds[-1], end / 1e6)
        print(f"{phase} | {len(rows)} | {len(ok)} | {len(errors)} | {actual:.2f} | "
              + " | ".join(f"{percentile(ok, p):.2f}" for p in (50, 95, 99))
              + f" | {percentile(peers, 99):.2f} | {percentile(delayed, 99):.2f} | {drain:.2f}")
        if errors:
            print(f"OVERLOADED p99 = {percentile(errors, 99):.2f} ms")
    assert seconds in ([2, 5, 2], [60, 300, 60])
    final = json.loads((root / "confirmed.json").read_text())
    assert len(final) == 64
    for balance, values in zip(final, confirmed):
        assert values and sorted(values) == list(range(balance, 1_000_000))
    gauges = list(samples(root, "worker"))
    assert len(gauges) >= sum(seconds) - 1
    assert all(0 <= row[3] <= 1000 and 0 <= row[4] <= 4 and 0 < row[5] <= 16384
               and row[7] == 64 for row in gauges)
    assert gauges[-1][6] > gauges[0][6]
    assert all(a[0] < b[0] and a[2] <= b[2] and a[6] <= b[6]
               for a, b in zip(gauges, gauges[1:]))
    start, duration, _ = seconds
    window = min(60, duration // 2)

    def rss(t):
        return median(row[1] for row in gauges if t <= row[0] / 1000 < t + window) / 2**20

    initial, last = rss(start), rss(start + duration - window)
    print(f"{len(gauges)} samples, RSS first/last {window}s of overload = "
          f"{initial:.2f}/{last:.2f} MiB, max {max(r[1] for r in gauges)/2**20:.2f} MiB")
    print(f"CPU {gauges[-1][2]-gauges[0][2]} s, max waiting {max(r[3] for r in gauges)}, "
          f"cache peak {max(r[5] for r in gauges)} B, evictions {gauges[-1][6]}, "
          f"verified {sum(map(len, confirmed))} mutations on {len(final)} objects")
    assert last - initial < 32, "investigate worker memory growth"


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("directory", type=Path)
    describe(parser.parse_args().directory)
