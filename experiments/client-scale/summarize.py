"""Reconcile client counters and balances, then summarize repeated runs by configuration."""

import argparse
import csv
import gzip
import json
import math
import re
import statistics
import sys
from collections import Counter, defaultdict
from pathlib import Path


CONFIG = (
    "series", "instrument", "service_group", "service_count", "peak_aggregation", "router_sha256", "loadgen_sha256",
    "mode", "profile", "clients", "objects", "cap",
    "period_s", "duration_s", "max_lag_ms", "timeout_s", "warmup", "policy",
)
COUNTS = (
    "scheduled", "admitted", "sent", "completed", "ok", "ok_in_window",
    "dropped", "dropped_cap", "dropped_late", "dropped_end", "null_dispatched",
    "errors", "timeouts", "peak_inflight",
    "unique_scheduled", "unique_sent", "unique_ok",
)
TIMING = (
    "goodput_rps", "drained_goodput_rps", "wall_s", "drain_s",
    "p50_ms", "p95_ms", "p99_ms", "schedule_p99_ms", "lag_p99_ms",
)
OUTCOME_PREFIXES = ("success_", "error_", "window_success_", "window_error_")
OUTCOME_METRICS = tuple(prefix + suffix for prefix in OUTCOME_PREFIXES
                        for suffix in ("sample_count", "p50_ms", "p95_ms", "p99_ms"))
WINDOW_METRICS = tuple(f"{stage}_{metric}" for stage in ("initial", "central")
                       for metric in ("seconds", "success_rps", "sent_over_scheduled", "errors"))
# Percentiles here describe a run. Medians and ranges below compare these run statistics.
REPEAT_METRICS = (
    "offered_rps", "sent_fraction", "goodput_rps", "drained_goodput_rps",
    "p95_ms", "p99_ms", "schedule_p99_ms", "lag_p99_ms", "peak_inflight",
    "ok_fraction_scheduled", "drop_fraction", "http_503_fraction_sent", "unknown_fraction_sent",
    "admitted_fraction", "dropped_cap", "dropped_late", "dropped_end",
    "http_503", "tcp_connections_opened", "peak_tcp_connections", "errors_in_window", "start_lag_ms",
    "unique_sent", "unique_ok", "router_cpu_cores", "mock_cpu_cores", "loadgen_cpu_cores",
) + OUTCOME_METRICS + WINDOW_METRICS


def load(path):
    with path.open(encoding="utf-8") as file:
        return json.load(file)


def ratio(num, den):
    return num / den if den else None


def compact(data):
    return json.dumps(data, sort_keys=True, separators=(",", ":"))


def warmup_result(audit):
    before, after = audit["before_remaining"], audit["after_remaining"]
    acks = audit["object_ok"]
    extra = sum(before.values()) - sum(after.values()) - sum(acks.values())
    if (set(before) != set(after) or not set(acks) <= set(before)
            or sum(acks.values()) != audit["acknowledged"] or extra != audit["applied"] - audit["acknowledged"]
            or set(audit["owners_before"]) != set(before) or audit["owners_before"] != audit["owners_after"]
            or not audit["stable_placement"]):
        return "failed", extra
    differences = {k: before[k] - after[k] - acks.get(k, 0) for k in before}
    differences = {k: v for k, v in differences.items() if v}
    recorded = {k: v["extra_applied"] for k, v in audit["mismatches"].items()}
    if differences != recorded:
        return "failed", extra
    if not differences:
        return "matched", 0
    replies, failures = audit["invoke_responses"], audit["client_error_kinds"]
    unconfirmed_ok = replies.get("OK", 0) - audit["acknowledged"]
    errors = sum(failures.values())
    compatible = (all(v > 0 for v in differences.values()) and
                  set(replies) <= {"OK", "UNAVAILABLE", "OVERLOADED"} and all(n >= 0 for n in replies.values()) and
                  set(failures) <= {"http_503", "transport", "timeout", "response_read"} and
                  sum(replies.values()) <= audit["acknowledged"] + errors and
                  failures.get("http_503", 0) <= replies.get("UNAVAILABLE", 0) + replies.get("OVERLOADED", 0) and
                  0 <= unconfirmed_ok <= errors - failures.get("http_503", 0) and
                  extra <= min(errors, unconfirmed_ok + replies.get("UNAVAILABLE", 0)))
    return ("unresolved_warmup" if compatible else "failed"), extra


def audit_case(folder, summary, row, check):
    audit = load(folder / "audit.json")
    before, after = audit["before_remaining"], audit["after_remaining"]
    object_ok = summary["object_ok"] or {}
    check(set(before) == set(after) and len(before) == row["objects"],
          "balance snapshot object sets differ")
    check(set(object_ok) <= set(before), "acknowledgment for an unknown object")
    balances = {obj: before[obj] - after[obj] for obj in before if obj in after}
    mismatches = [obj for obj, delta in balances.items() if delta != object_ok.get(obj, 0)]
    check(not mismatches, f"balance mismatch for {len(mismatches)} objects")
    applied = sum(balances.values())
    check(applied == row["ok"] == sum(object_ok.values()), "total debits differ from acknowledgments")
    check(audit["acknowledged"] == row["ok"] and audit["applied"] == applied,
          "audit totals differ from recomputed counts")
    check(audit["object_ok"] == object_ok, "audit acknowledgment counts differ from client counts")
    check(set(audit["owners_before"]) == set(before) and audit["owners_before"] == audit["owners_after"]
          and audit["stable_placement"], "owner or epoch changed during run")
    workers = defaultdict(int)
    for obj, owner in audit["owners_before"].items():
        workers[owner["worker_id"]] += object_ok.get(obj, 0)
    by_worker = audit["worker_acknowledged"]
    check(all(by_worker.get(w, 0) == workers[w] for w in set(workers) | set(by_worker)),
          "worker acknowledgment counts differ from placements")
    responses = audit["invoke_responses"]
    check(row["ok"] <= responses.get("OK", 0) and sum(responses.values()) <= row["sent"],
          "gateway invoke counters fall outside client counts")
    if not row["unknown_fraction_sent"]:
        check(sum(responses.values()) == row["sent"] and responses.get("OK", 0) == row["ok"],
              "gateway counters differ from confirmed client outcomes")
    row["applied"] = applied
    row["measurement_extra_applied"] = applied - row["ok"]
    row["balance_mismatches"] = len(mismatches)
    row["gateway_responses"] = compact(audit["invoke_responses"])
    row["worker_acknowledged"] = compact(audit["worker_acknowledged"])
    return audit.get("audit_status")


def process_usage(folder, row):
    bounds = {}
    with gzip.open(folder / "samples.jsonl.gz", "rt", encoding="utf-8") as file:
        for line in file:
            sample = json.loads(line)
            for process, counters in sample["processes"].items():
                if not counters["rss_kib"]:  # ps can return zeros while reaping the generator.
                    continue
                if process == "loadgen" and counters.get("live", row["service_count"]) != row["service_count"]:
                    continue
                point = sample["elapsed_s"], counters["cpu_s"]
                if process not in bounds:
                    bounds[process] = [point, point]
                bounds[process][1] = point
    for process in ("router", "mock", "loadgen"):
        if process == "loadgen" and process not in bounds:
            continue
        (t0, cpu0), (t1, cpu1) = bounds[process]
        row[f"{process}_cpu_cores"] = ratio(cpu1 - cpu0, t1 - t0)


def check_services(folder, summary, row, check):
    shards = sorted((folder / "services").glob("s*/summary.json"))
    count, population = row["service_count"], row["clients"]
    check(len(shards) == count, "service count differs from the number of process summaries")
    children = [load(path) for path in shards]
    if not children:
        return
    check(sorted(s["shard_index"] for s in children) == list(range(count)), "missing or repeated shard index")
    check(row["peak_aggregation"] == ("exact" if count == 1 else "sum_of_service_peaks_upper_bound"),
          "incorrect peak aggregation label")
    check(row["wall_s"] == max(s["wall_s"] for s in children) and
          row["start_lag_ms"] == max(s["start_lag_ms"] for s in children), "service observation windows differ")
    cycles, remainder = divmod(row["scheduled"], population)
    buckets = defaultdict(Counter)
    for path, child in zip(shards, children):
        i = child["shard_index"]
        assigned = (population + count - 1 - i) // count
        planned = cycles * assigned + (remainder + count - 1 - i) // count
        check(child["shards"] == count and child["global_clients"] == population and child["clients"] == assigned
              and child["cap"] == row["cap"] // count + int(i < row["cap"] % count),
              f"service {i} population or pool size differs")
        if row["mode"] != "closed":
            check(child["scheduled"] == planned and child["unique_scheduled"] == min(planned, assigned),
                  f"service {i} scheduled ID coverage differs")
        for field in ("mode", "profile", "objects", "period_s", "duration_s", "seed", "max_lag_ms",
                      "timeout_s", "prefix", "start_at_unix_ns", "start_utc", "end_utc"):
            check(child[field] == summary[field], f"service {i} differs for {field}")
        check(child["unique_ok"] <= child["unique_sent"] <= child["unique_scheduled"], f"service {i} unique ID counts differ")
        for sec in load(path.parent / "seconds.json"):
            buckets[sec["second"]].update({k: v for k, v in sec.items() if k != "second"})
    for field in COUNTS + ("cap", "tcp_connections_opened", "peak_tcp_connections"):
        check(sum(s[field] for s in children) == summary[field], f"sum across services differs for {field}")
    maps = ["object_ok", "http_codes", "error_kinds"] + [k for k in summary if k.endswith("histogram_ns")]
    for field in maps:
        total = Counter()
        for child in children:
            total.update(child[field])
        check(total == Counter(summary[field]), f"{field} differs from pooled service counts")
    seconds = load(folder / "seconds.json")
    for sec in seconds:
        check(buckets.pop(sec["second"], {}) == {k: v for k, v in sec.items() if k != "second"},
              f"pooled service counts differ at second {sec['second']}")
    check(not buckets, "aggregate timeline ends before service timelines")


def check_samples(folder, summary, row, check):
    seconds = load(folder / "seconds.json")
    check([s["second"] for s in seconds] == list(range(len(seconds))), "per-second timeline has gaps")
    # Bucket sends by attempt start and outcomes by completion. These ratios do not follow a request cohort.
    full = math.floor(row["duration_s"])
    check(len(seconds) >= full, "per-second timeline ends before the admission window")
    for stage, samples in (("initial", seconds[:min(2, full)]), ("central", seconds[2:max(2, full - 1)])):
        sent = sum(s["sent"] for s in samples)
        planned = sum(s["scheduled"] for s in samples)
        ok = sum(s["ok"] for s in samples)
        row[stage + "_seconds"] = len(samples)
        row[stage + "_success_rps"] = ratio(ok, len(samples))
        row[stage + "_sent_over_scheduled"] = ratio(sent, planned) if row["mode"] != "null" else None
        row[stage + "_errors"] = sum(s["completed"] for s in samples) - ok if samples else None
    for metric in ("scheduled", "dropped", "sent", "completed", "ok", "null_dispatched"):
        check(sum(s[metric] for s in seconds) == row[metric], f"per-second counts disagree for {metric}")
    totals = {"": row["sent"], "schedule_": row["sent"], "lag_": row["admitted"]}
    if row["instrument"] == "v2":
        success, error, ws, we = (summary[k + "histogram_ns"] for k in OUTCOME_PREFIXES)
        attempt = summary["histogram_ns"]
        row["errors_in_window"] = sum(we.values())
        totals.update(zip(OUTCOME_PREFIXES, (row["ok"], row["errors"], row["ok_in_window"], row["errors_in_window"])))
        for bound in set(attempt) | set(success) | set(error) | set(ws) | set(we):
            check(attempt.get(bound, 0) == success.get(bound, 0) + error.get(bound, 0)
                  and ws.get(bound, 0) <= success.get(bound, 0) and we.get(bound, 0) <= error.get(bound, 0),
                  f"inconsistent outcome counts at histogram bound {bound}")
        # A partial last second can contain completions from both sides of the deadline.
        for name, count in (("ok", row["ok_in_window"]), ("errors", row["errors_in_window"])):
            values = [s["ok"] if name == "ok" else s["completed"] - s["ok"] for s in seconds]
            duration = row["duration_s"]
            check(sum(values[:math.floor(duration)]) <= count <= sum(values[:math.ceil(duration)]),
                  f"in-window {name} differs from per-second records")
    for prefix, total in totals.items():
        bins = sorted((int(bound), n) for bound, n in summary[prefix + "histogram_ns"].items())
        check(sum(n for _, n in bins) == total, f"{prefix}histogram count differs")
        if row["instrument"] == "v2":
            check(summary[prefix + "sample_count"] == total, f"{prefix}sample_count differs")
        for p in (50, 95, 99):
            name = f"{prefix}p{p}_ms"
            if not total:
                if name in row:
                    row[name] = None
                continue
            accumulated = 0
            for bound, n in bins:
                accumulated += n
                if accumulated * 100 >= p * total:
                    check(math.isclose(summary[name], bound / 1e6), f"{name} differs from histogram")
                    break


def case(folder, raw):
    summary = load(folder / "summary.json")
    mode = summary["mode"]
    fixture = mode in ("open", "closed")
    config = load(folder / "config.json") if fixture else {}
    path = folder.relative_to(raw)
    row = dict(case=str(path), series=str(path.parent) if path.parent != Path(".") else raw.name)
    row["instrument"] = "v2" if "tcp_connections_opened" in summary else "v1"
    row["service_group"] = "services" in summary
    row["service_count"] = summary.get("services", 1)
    row["peak_aggregation"] = summary.get("peak_aggregation", "exact")
    row["router_sha256"] = config.get("binary_sha256", {}).get("router", "")
    row["loadgen_sha256"] = config.get("binary_sha256", {}).get("loadgen", "")
    row.update({name: summary[name] for name in ("mode", "profile", "clients", "objects", "cap",
                                                "period_s", "duration_s", "max_lag_ms", "timeout_s")})
    row["warmup"] = config.get("warmup", "")
    row["policy"] = config.get("policy", "")
    row["seed"] = summary["seed"]
    row["start_lag_ms"] = summary.get("start_lag_ms")
    row["target_rps"] = summary["target_rps"]
    row.update({name: summary[name] for name in COUNTS + TIMING})
    for name in ("tcp_connections_opened", "peak_tcp_connections") + OUTCOME_METRICS:
        row[name] = summary[name] if row["instrument"] == "v2" else None
    row["errors_in_window"] = None

    failures = []

    def check(condition, message):
        if not condition:
            failures.append(message)

    row["warmup_audit_status"] = row["warmup_extra_applied"] = None
    warmup_audit = folder / "warmup" / "audit.json"
    if warmup_audit.is_file():
        audit = load(warmup_audit)
        status, extra = warmup_result(audit)
        row["warmup_audit_status"] = status
        row["warmup_extra_applied"] = extra
        check(status != "failed" and audit.get("audit_status", status) == status, "warmup audit failed")

    check(mode in ("open", "closed", "null", "echo"), "unknown mode")
    check(all(type(row[name]) is int and row[name] >= 0 for name in COUNTS),
          "counters must be nonnegative integers")
    scheduled, sent, ok = (row[name] for name in ("scheduled", "sent", "ok"))
    check(scheduled == row["admitted"] + row["dropped"], "scheduled != admitted + dropped")
    check(row["admitted"] == sent + row["null_dispatched"], "admitted != sent + null_dispatched")
    check(row["dropped"] == sum(row["dropped_" + kind] for kind in ("cap", "late", "end")),
          "dropped slots differ from sum by cause")
    check((sent == 0 if mode == "null" else row["null_dispatched"] == 0), "unexpected dispatch type")
    check(sent == row["completed"] == ok + row["errors"], "sent/completed/outcome counts differ")
    check(row["ok_in_window"] <= ok and row["timeouts"] <= row["errors"], "outcome subset exceeds total")
    check(row["unique_ok"] <= row["unique_sent"] <= row["unique_scheduled"] <= row["clients"],
          "unique client counts out of order")
    for kind in ("scheduled", "sent", "ok"):
        check(row["unique_" + kind] <= row[kind], f"unique_{kind} exceeds {kind}")
    if mode in ("open", "null", "echo"):
        duration, period = (round(row[key] * 1e9) for key in ("duration_s", "period_s"))
        planned = (duration * row["clients"] + period - 1) // period
        check(scheduled == planned, "scheduled count differs from duration, period and population")
        check(row["unique_scheduled"] == min(planned, row["clients"]),
              "unique scheduled ID count differs from round-robin plan")
    check(row["peak_inflight"] <= row["cap"], "peak concurrency exceeds cap")
    if row["instrument"] == "v2":
        opened, peak = row["tcp_connections_opened"], row["peak_tcp_connections"]
        check(0 <= peak <= opened and peak <= row["cap"], "invalid TCP connection counts")
        check(mode != "null" or opened == 0, "null control opened TCP connections")
    check(row["duration_s"] > 0 and row["wall_s"] > 0, "nonpositive observation window")
    for rate, count, window in (("goodput_rps", "ok_in_window", "duration_s"),
                                ("drained_goodput_rps", "ok", "wall_s")):
        if row[window] > 0:
            check(math.isclose(row[rate], row[count] / row[window], rel_tol=1e-5, abs_tol=.001),
                  f"{rate} differs from {count}/{window}")

    codes = summary["http_codes"] or {}
    row["http_codes"] = compact(codes)
    errors = summary["error_kinds"] or {}
    row["error_kinds"] = compact(errors)
    check(sum(errors.values()) == row["errors"], "error counts differ from sum by cause")
    check(row["timeouts"] == errors.get("timeout", 0), "timeout count differs")
    check_samples(folder, summary, row, check)
    row["offered_rps"] = ratio(scheduled, row["duration_s"])
    row["admitted_fraction"] = ratio(row["admitted"], scheduled)
    row["sent_fraction"] = ratio(sent, scheduled) if mode != "null" else None
    row["drop_fraction"] = ratio(row["dropped"], scheduled)
    row["ok_fraction_sent"] = ratio(ok, sent)
    row["ok_fraction_scheduled"] = ratio(ok, scheduled)
    row["http_503_fraction_sent"] = None
    row["http_503"] = None
    row["no_http_status_fraction_sent"] = None
    row["unknown_fraction_sent"] = None
    row["passes_plan"] = None
    row["applied"] = row["balance_mismatches"] = None
    row["measurement_extra_applied"] = row["measurement_audit_status"] = None
    row["gateway_responses"] = row["worker_acknowledged"] = None
    row["router_cpu_cores"] = row["mock_cpu_cores"] = row["loadgen_cpu_cores"] = None
    if mode != "null":
        http = sum(codes.values())
        check(http <= sent, "HTTP responses exceed sent requests")
        row["http_503"] = codes.get("503", 0)
        row["http_503_fraction_sent"] = ratio(row["http_503"], sent)
        row["no_http_status_fraction_sent"] = ratio(sent - http, sent)
        unknown = sum(errors.get(kind, 0) for kind in ("timeout", "transport", "response_read", "invalid_response"))
        row["unknown_fraction_sent"] = ratio(unknown, sent)
    if row["service_group"]:
        check_services(folder, summary, row, check)
    if fixture:
        check(row["service_group"] == config.get("service_group", False)
              and row["service_count"] == config.get("services", 1), "fixture and load generator service counts differ")
        for field in ("mode", "clients", "profile", "objects", "cap", "seed"):
            check(config[field] == row[field], f"fixture and client configuration differ for {field}")
        previous = len(failures)
        recorded = audit_case(folder, summary, row, check)
        measured_status = "matched" if len(failures) == previous else "failed"
        check(recorded is None or recorded == measured_status, "recorded measurement audit status differs")
        row["measurement_audit_status"] = "matched" if len(failures) == previous else "failed"
        process_usage(folder, row)

    warnings = []
    if row["start_lag_ms"] is not None and row["start_lag_ms"] > row["max_lag_ms"]:
        warnings.append("service_start_after_dispatch_tolerance")
    if row["dropped"]:
        warnings.append("client_drops")
    if row["errors"]:
        warnings.append("failed_attempts")
    if row["ok_in_window"] < ok:
        warnings.append("successes_after_window")
    if mode != "null" and row["unique_sent"] < row["unique_scheduled"]:
        warnings.append("scheduled_clients_without_attempt")
    if mode == "open" and not failures and scheduled:
        row["passes_plan"] = int(100 * ok >= 99 * scheduled and 100 * row["ok_in_window"] >= 95 * scheduled)
    row["observations"] = "|".join(warnings)
    row["check_errors"] = "|".join(failures)
    return row


def groups(rows):
    grouped = defaultdict(list)
    for row in rows:
        key = tuple(row[name] for name in CONFIG)
        grouped[key].append(row)
    result = []
    for key, cases in sorted(grouped.items()):
        valid = [row for row in cases if not row["check_errors"]]
        group = dict(zip(CONFIG, key))
        group.update(runs=len(cases), valid_runs=len(valid))
        failed = sorted(row["case"] for row in cases if row["measurement_audit_status"] == "failed")
        group["measurement_failed_runs"] = len(failed)
        group["measurement_failed_cases"] = "|".join(failed)
        group["unresolved_warmup_runs"] = sum(row["warmup_audit_status"] == "unresolved_warmup" for row in cases)
        decisions = [row["passes_plan"] for row in valid if row["passes_plan"] is not None]
        group["passes_plan_runs"] = sum(decisions) if decisions else None
        for metric in REPEAT_METRICS:
            values = [row[metric] for row in valid if row[metric] is not None]
            for label, func in (("median", statistics.median), ("min", min), ("max", max)):
                group[f"{metric}_{label}"] = func(values) if values else None
        result.append(group)
    return result


def write_csv(path, rows):
    with path.open("w", newline="", encoding="utf-8") as out:
        writer = csv.DictWriter(out, fieldnames=rows[0], lineterminator="\n")
        writer.writeheader()
        for row in rows:
            writer.writerow({k: format(v, ".12g") if isinstance(v, float) else v for k, v in row.items()})


def case_dirs(raw, filename):
    return {f.parent for f in raw.rglob(filename) if "warmup" not in f.relative_to(raw).parts and
            not (f.parent.parent.name == "services" and re.fullmatch(r"s\d+", f.parent.name))}


def summarize(raw, dest, manifests=()):
    dirs = case_dirs(raw, "summary.json")
    partial = case_dirs(raw, "config.json") - dirs
    if partial:
        raise SystemExit("unfinished cases: " + ", ".join(str(p.relative_to(raw)) for p in sorted(partial)))
    if manifests:
        from replay import parse_manifest
        expected = {item.key for manifest in manifests for item in parse_manifest(manifest, re.compile(".*"))}
        actual = {str(Path(raw.name, d.name)) if d.parent == raw else str(d.relative_to(raw)) for d in dirs}
        if expected != actual:
            raise SystemExit(f"case set differs from manifests: missing={sorted(expected-actual)}, extra={sorted(actual-expected)}")
    files = [d / "summary.json" for d in sorted(dirs)]
    if not files:
        raise SystemExit(f"{raw}: no summary.json")
    rows = []
    for file in files:
        try:
            rows.append(case(file.parent, raw))
        except (OSError, ValueError, KeyError, TypeError) as error:
            raise SystemExit(f"{file.parent}: {error}") from error
    dest.mkdir(parents=True, exist_ok=True)
    write_csv(dest / "cases.csv", rows)
    stats = groups(rows)
    write_csv(dest / "configs.csv", stats)
    for row in rows:
        if row["check_errors"]:
            print(f"{row['case']}: {row['check_errors']}", file=sys.stderr)
    print(f"{len(rows)} runs, {len(stats)} configurations")
    return int(any(row["check_errors"] for row in rows))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("raw", type=Path, help="directory containing case folders, optionally grouped by series")
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--manifest", type=Path, action="append", default=[],
                        help="require exactly the cases in the supplied replay manifest(s)")
    args = parser.parse_args()
    sys.dont_write_bytecode = True
    sys.exit(summarize(args.raw, args.out, args.manifest))
