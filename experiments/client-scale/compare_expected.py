#!/usr/bin/env python3
"""Verify the published list of failed measurement audits against the strict results."""

import argparse
import csv
from pathlib import Path
import sys

sys.dont_write_bytecode = True
import summarize
from stand import responses

FIELDS = ("acknowledged", "applied", "delta", "objects", "gateway_ok", "gateway_unavailable", "client_transport")


def indexed(path):
    with path.open(newline="") as stream:
        rows = list(csv.DictReader(stream))
    result = {row["case"]: row for row in rows}
    if not result or len(result) != len(rows):
        raise ValueError(f"{path}: empty CSV or duplicate case name")
    return result


def compare_case(folder, row, expected):
    key = row["case"]
    audit = summarize.load(folder / "audit.json")
    summary = summarize.load(folder / "summary.json")
    if not audit["stable_placement"] or audit["owners_before"] != audit["owners_after"]:
        raise ValueError(f"{key}: placement changed")
    before, after = audit["before_remaining"], audit["after_remaining"]
    object_ok = summary["object_ok"]
    debits = {obj: balance - after[obj] for obj, balance in before.items()}
    offsets = {obj: debit - object_ok.get(obj, 0) for obj, debit in debits.items()}
    changed = {obj: n for obj, n in offsets.items() if n}
    if not changed or min(changed.values()) < 0:
        raise ValueError(f"{key}: expected only excess debits on affected objects")
    mismatch = {obj: dict(before=before[obj], after=after[obj], applied=debits[obj],
                          acknowledged=object_ok.get(obj, 0), extra_applied=n) for obj, n in changed.items()}
    if mismatch != audit["mismatches"]:
        raise ValueError(f"{key}: per-object audit disagrees with balances and client counts")

    b, a = (responses((folder / f"metrics-{stage}.prom").read_text()) for stage in ("before", "after"))
    gateway = {code: a.get(code, 0) - b.get(code, 0) for code in a.keys() | b.keys()}
    if gateway != audit["invoke_responses"] or audit["client_error_kinds"] != summary["error_kinds"]:
        raise ValueError(f"{key}: audit differs from the original response counters")
    actual = dict(acknowledged=sum(object_ok.values()), applied=sum(debits.values()), delta=sum(offsets.values()),
                  objects=len(changed), gateway_ok=gateway.get("OK", 0), gateway_unavailable=gateway.get("UNAVAILABLE", 0),
                  client_transport=summary["error_kinds"].get("transport", 0))
    if actual != {field: int(expected[field]) for field in FIELDS}:
        raise ValueError(f"{key}: measured exception differs from expected: {actual}")
    allowed = [f"balance mismatch for {len(changed)} objects", "total debits differ from acknowledgments"]
    if sorted(row["check_errors"].split("|")) != sorted(allowed):
        raise ValueError(f"{key}: unexpected strict errors: {row['check_errors']}")
    return f"{key}: +{actual['delta']} debits across {actual['objects']} objects unresolved by request ID"


def compare(raw, cases_csv, expected_csv):
    cases, expected = indexed(cases_csv), indexed(expected_csv)
    dirs = summarize.case_dirs(raw, "summary.json")
    if summarize.case_dirs(raw, "config.json") - dirs or {str(d.relative_to(raw)) for d in dirs} != cases.keys():
        raise ValueError("case directories differ from strict CSV or contain unfinished measurements")
    failed = {key for key, row in cases.items() if row["check_errors"]}
    if failed != expected.keys():
        raise ValueError(f"strict failures differ from expected: unlisted={sorted(failed - expected.keys())}, "
                         f"missing={sorted(expected.keys() - failed)}")
    notes = []
    for folder in sorted(dirs):
        row = summarize.case(folder, raw)
        key = row["case"]
        if row["check_errors"] != cases[key]["check_errors"]:
            raise ValueError(f"{key}: strict CSV errors differ from a fresh audit")
        if key in expected:
            for field in ("ok", "applied", "balance_mismatches", "gateway_responses", "error_kinds"):
                if str(row[field]) != cases[key][field]:
                    raise ValueError(f"{key}: {field} differs between strict CSV and raw case")
            notes.append(compare_case(folder, row, expected[key]))
    for note in notes:
        print(note)
    print("checked known discrepancies; strict audit still fails")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("raw", type=Path)
    parser.add_argument("--cases", required=True, type=Path, help="cases.csv from strict summarize.py")
    parser.add_argument("--expected", required=True, type=Path, help="published measured-exceptions.csv")
    args = parser.parse_args()
    try:
        compare(args.raw, args.cases, args.expected)
    except (OSError, KeyError, ValueError, TypeError) as error:
        parser.exit(1, f"{error}\n")
