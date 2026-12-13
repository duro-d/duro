#!/usr/bin/env python3
"""Rehearse the external storage checks with disposable, separate processes."""

import argparse
from contextlib import contextmanager
import json
import os
from pathlib import Path
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[1]


@contextmanager
def stand():
    # A fresh etcd cluster cannot share a previous controller's term or data.
    with subprocess.Popen(
        [ROOT / "target/debug/state-stand"], stdout=subprocess.PIPE, text=True,
        env=dict(os.environ, DURO_STAND_LISTEN="127.0.0.1:0", DURO_STAND_LEASE_S="9"),
    ) as proc:
        try:
            record = json.loads(proc.stdout.readline())
            assert record["operation"] == "start" and record["durable"] is False
            yield record["address"]
        finally:
            proc.terminate()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--policy", choices=("hrw", "load"), action="append", default=[],
                        help="also check a gateway against its own external stand, repeat for each policy")
    args = parser.parse_args()
    with stand() as endpoint:
        subprocess.run(
            ["cargo", "test", "--locked", "--all-features", "--test", "worker", "--",
             "conformance::external_storage_wire_contract", "--ignored", "--exact"],
            env=dict(os.environ, DURO_CONTRACT_STATE="http://" + endpoint),
            check=True, cwd=ROOT, timeout=180,
        )
    for policy in args.policy:
        with stand() as endpoint:
            subprocess.run(
                [sys.executable, ROOT / "e2e/router.py", "--state", endpoint,
                 "--artifacts", ROOT / "results/external", "--policy", policy],
                cwd=ROOT, check=True,
            )


if __name__ == "__main__":
    main()
