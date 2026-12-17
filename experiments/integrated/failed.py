"""Read-only reconciliation of a failed window with a large retry backlog."""

import json
import sys
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from verify import describe, history, rows


def receipts(lab):
    # No payloads. One statement snapshot including the entire benchmark set.
    query = """SELECT convert_from(o.object_id, 'UTF8'), convert_from(r.request_id, 'UTF8')
               FROM receipts r JOIN objects o ON r.object_id=o.id
               WHERE r.request_id <> 'init' ORDER BY o.id, r.request_id"""
    return [line.split("|") for line in lab.sql(query).splitlines()]


def capture(lab, path, balances, files):
    def read(obj):
        data = lab.call("read", {"object_id": f"b{obj}"})["kv"]
        assert data["pad"] == "x" * 1000
        return obj, data["remaining"]

    before = receipts(lab)
    with ThreadPoolExecutor(8) as pool:
        final = dict(pool.map(read, balances))
    after = receipts(lab)
    result = {"receipts": before, "unchanged": before == after, "final": final, "initial": balances}
    (path / "diagnostic.json").write_text(json.dumps(result))
    validate(result, files)


def validate(result, files):
    values, reads, pending = history(files)
    observed = {(int(obj[1:]), rid) for obj, rid in result["receipts"] if obj.startswith("b")}
    assert result["unchanged"] and len(observed) == len(result["receipts"])
    ack = {
        (obj, prefix + str(i))
        for prefix, f in files
        for i, obj, op, _, _, _, _, v in rows(f)
        if op == "invoke" and v >= 0
    }
    assert ack <= observed <= ack.union(pending)
    initial = {int(k): v for k, v in result["initial"].items()}
    final = {int(k): v for k, v in result["final"].items()}
    counts = Counter(obj for obj, _ in observed)
    assert final.keys() == initial.keys() and set(counts).union(reads) <= final.keys()
    assert all(obj in initial for obj, _ in pending)
    for obj, v in initial.items():
        assert final[obj] == v - counts[obj]
        assert len(values[obj]) == len(set(values[obj]))
        assert all(final[obj] <= x < v for x in values[obj])
        assert all(final[obj] <= x <= v for x in reads[obj])
    print(
        "acknowledged",
        len(ack),
        "pending",
        len(pending),
        "additional receipts",
        len(observed - ack),
        "without receipt",
        len(set(pending) - observed),
        "balances",
        len(final),
    )


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("enable Python assertions")
    for path in map(Path, sys.argv[1:]):
        files = [
            (f.name.split("--")[0] + "-", f) for f in sorted(path.glob("*--*.csv*"), reverse=True)
        ]
        stats = json.loads((path / "stats.json").read_text())
        for k, v in describe(files[-1][1], stats["seconds"]).items():
            assert stats[k] == v
        validate(json.loads((path / "diagnostic.json").read_text()), files)
