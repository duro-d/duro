#!/usr/bin/env python3
"""Replay a unit spend after the fixture worker loses its commit reply."""

import argparse
import json
from pathlib import Path
import sys
import time

sys.dont_write_bytecode = True
import stand


def check_case(url, admin, token, obj, reuse_id, journal):
    def record(step, **values):
        print(json.dumps(dict(object_id=obj, step=step, **values)), file=journal, flush=True)

    def invoke(step, request, status, code=None):
        started = time.time_ns()
        response = stand.e2e.request(url + "/v1/invoke", request, token)
        record(step, request=request, status=response[0], response=json.loads(response[1]),
               started_unix_ns=started, finished_unix_ns=time.time_ns())
        return stand.e2e.expect(response, status, code)

    def receipts(step, expected):
        actual = stand.spend_receipts(admin, obj, obj + "-")
        record(step, receipts=actual)
        if actual != expected:
            raise ValueError(f"{obj}: expected receipts {expected} at {step}, got {actual}")

    def balance(step, expected):
        reply = stand.e2e.expect(stand.e2e.request(url + "/v1/read", {"object_id": obj}, token))
        actual = reply["kv"]["remaining"]
        record(step, expected=expected, observed=actual)
        if actual != expected:
            raise ValueError(f"{obj}: expected balance {expected} at {step}, got {actual}")

    initial = stand.QUOTA
    original = dict(object_id=obj, request_id=f"{obj}-first", method="spend", argument={"amount": 1})
    retry = dict(original, request_id=original["request_id"] if reuse_id else f"{obj}-second")
    record("prepared", reuse_id=reuse_id, original=original, retry=retry)
    balance("before", initial)
    owner = stand.e2e.expect(stand.e2e.request(admin + "/owner?object_id=" + obj))
    fault = dict(kind="postcommit", worker_id=owner["worker_id"], count=1)
    stand.e2e.expect(stand.e2e.request(admin + "/fault", fault), 204)
    record("fault_armed", fault=fault, owner=owner)
    invoke("first_reply", original, 503, "UNAVAILABLE")
    balance("after_unavailable", initial - 1)
    saved = {original["request_id"]: {"remaining": initial - 1}}
    receipts("receipts_after_unavailable", saved)
    receipt = invoke("retry_reply", retry, 200)
    expected = initial - (1 if reuse_id else 2)
    if receipt["result"] != {"remaining": expected}:
        raise ValueError(f"{obj}: unexpected receipt {receipt}")
    balance("after_retry", expected)
    saved[retry["request_id"]] = receipt["result"]
    receipts("receipts_after_retry", saved)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bin", required=True, type=Path, help="directory with router and mock")
    parser.add_argument("--out", required=True, type=Path, help="new directory for the HTTP history")
    args = parser.parse_args()
    args.out.mkdir(parents=True, exist_ok=False)
    stand.save(args.out / "config.json", {
        "fault": "one postcommit worker failure per object", "client_processes": 1,
        "starting_quota": stand.QUOTA, "etcd_image": stand.e2e.ETCD,
        "binary_sha256": {name: stand.checksum(args.bin / name) for name in ("router", "mock")},
    })
    with stand.stand(args.bin, args.out) as (url, _, admin, token, _):
        stand.quota_objects(url, token, ("q0", "q1"))
        with (args.out / "history.jsonl").open("x") as journal:
            check_case(url, admin, token, "q0", True, journal)
            check_case(url, admin, token, "q1", False, journal)


if __name__ == "__main__":
    main()
