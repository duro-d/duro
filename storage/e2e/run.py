#!/usr/bin/env python3
"""Run the Execution contract and both gateway policies against PostgreSQL."""

import argparse
from contextlib import contextmanager
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import uuid

ROOT = Path(__file__).resolve().parents[2]
sys.dont_write_bytecode = True
sys.path.insert(0, str(ROOT))
from routing.e2e.run import eventually, ports, request, stop

POSTGRES = "postgres:18-alpine"
CONTRACT = "conformance::external_storage_wire_contract"
HISTORY = """
SELECT coalesce(json_agg(h ORDER BY object_id, target_epoch, transition_id), '[]'::json)
FROM (
    SELECT convert_from(o.object_id, 'UTF8') AS object_id,
           convert_from(t.transition_id, 'UTF8') AS transition_id,
           convert_from(t.source_worker, 'UTF8') AS source,
           t.source_epoch, convert_from(t.target_worker, 'UTF8') AS target,
           t.target_epoch, t.phase, t.is_current
    FROM transfers t JOIN objects o ON o.id = t.object_id
) h
"""


def query(container, sql):
    return subprocess.check_output(
        ["docker", "exec", container, "psql", "-XAt", "-v", "ON_ERROR_STOP=1",
         "-U", "duro", "-d", "duro", "-c", sql], text=True,
    ).strip()


def save(path, data):
    path.write_text(json.dumps(data, indent=2) + "\n", encoding="utf-8")


@contextmanager
def fresh_storage(binary, logs):
    logs.mkdir(parents=True)
    name = "duro-storage-e2e-" + uuid.uuid4().hex
    subprocess.run(
        ["docker", "run", "--rm", "-d", "--name", name, "-p", "127.0.0.1::5432",
         "-e", "POSTGRES_USER=duro", "-e", "POSTGRES_DB=duro", "-e", "POSTGRES_PASSWORD=duro", POSTGRES],
        check=True, stdout=subprocess.DEVNULL,
    )
    try:
        db = subprocess.check_output(["docker", "port", name, "5432/tcp"], text=True).strip()
        eventually(lambda: subprocess.run(
            ["docker", "exec", name, "pg_isready", "-h", "127.0.0.1", "-U", "duro", "-d", "duro"],
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
        ).returncode == 0, timeout=30)
        state, http = ports(2)
        env = dict(os.environ, DURO_STORAGE_DATABASE_URL=f"postgres://duro:duro@{db}/duro?sslmode=disable",
                   DURO_STORAGE_LISTEN=state, DURO_STORAGE_HTTP_LISTEN=http, DURO_STORAGE_LOG_LEVEL="debug")
        for key in ("DURO_STORAGE_PATRONI_NODES", "DURO_STORAGE_PATRONI_SYSTEM_ID"):
            env.pop(key, None)
        with (logs / "storage.log").open("w") as log:
            subprocess.run([binary, "-migrate"], env=env, stdout=log, stderr=subprocess.STDOUT, check=True)
            server = subprocess.Popen([binary], env=env, stdout=log, stderr=subprocess.STDOUT)
            try:
                eventually(lambda: request("http://" + http + "/readyz")[0] == 200)
                before = query(name, "SELECT controller_term, (SELECT count(*) FROM objects) FROM controller")
                if before != "0|0":
                    raise RuntimeError(f"database is not fresh: {before}")
                save(logs / "database.json", {"postgresql": query(name, "SHOW server_version"),
                                              "initial_term": 0, "initial_objects": 0})
                yield state, name
                (logs / "storage.prom").write_text(request("http://" + http + "/metrics")[1], encoding="utf-8")
            finally:
                stop(server)
    finally:
        subprocess.run(["docker", "rm", "-f", name], check=True, stdout=subprocess.DEVNULL)


def run_with_log(command, logs, *, env=None):
    path = logs / "scenario.log"
    with path.open("w") as output:
        result = subprocess.run(command, cwd=ROOT / "execution", stdout=output, stderr=subprocess.STDOUT, env=env)
    print(path.read_text(encoding="utf-8", errors="replace"), end="", flush=True)
    result.check_returncode()


def check_history(container, logs, scenario):
    history = json.loads(query(container, HISTORY))
    save(logs / "placement-history.json", history)
    expected_balance = "5" if scenario == "contract" else "7"
    balance = query(container, """
        SELECT convert_from(k.value, 'UTF8')
        FROM object_kv k JOIN objects o ON o.id = k.object_id
        WHERE k.key = convert_to('remaining', 'UTF8') AND o.published
    """)
    if balance != expected_balance:
        raise RuntimeError(f"{scenario}: expected PostgreSQL balance {expected_balance}, got {balance}")
    if scenario == "contract":
        if len(history) != 1 or history[0]["phase"] != 3 or not history[0]["is_current"]:
            raise RuntimeError("expected one completed transfer from the external contract")
    else:
        events = json.loads((logs / "scenarios.json").read_text(encoding="utf-8"))
        by_id = {row["transition_id"]: row for row in history}
        for action, current in (("manual move", False), ("process loss and confirmed mutation", True)):
            event = next(row for row in events if row["scenario"] == action)
            persisted = by_id[event["transition_id"]]
            if (persisted["object_id"] != "q" or persisted["phase"] != 3
                    or persisted["is_current"] != current or persisted["target_epoch"] != event["epoch"]
                    or persisted["target"] != (event.get("current") or event["worker"])):
                raise RuntimeError(f"PostgreSQL transfer does not match the gateway event: {action}")
    save(logs / "result.json", {"scenario": scenario, "remaining": int(balance)})


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--artifacts", type=Path, required=True, help="empty output directory")
    parser.add_argument("--bin-dir", type=Path, default=ROOT / "execution/target/debug")
    parser.add_argument("--contract-test", type=Path, help="prebuilt Rust worker test binary")
    parser.add_argument("--scenario", choices=("contract", "hrw", "load"), action="append",
                        help="run a subset; by default run all three")
    args = parser.parse_args()
    artifacts = args.artifacts.resolve()
    artifacts.mkdir(parents=True, exist_ok=True)
    if any(artifacts.iterdir()):
        parser.error("--artifacts must be empty")
    scenarios = args.scenario or ("contract", "hrw", "load")
    if len(set(scenarios)) != len(scenarios):
        parser.error("--scenario cannot be repeated with the same value")
    with tempfile.TemporaryDirectory(prefix="duro-storage-e2e-") as work:
        binary = Path(work) / "storage"
        subprocess.run(["go", "build", "-mod=readonly", "-o", binary, "./cmd/storage"], cwd=ROOT / "storage", check=True)
        for scenario in scenarios:
            logs = artifacts / scenario
            with fresh_storage(binary, logs) as (state, container):
                if scenario == "contract":
                    command = ([args.contract_test.resolve()] if args.contract_test else
                               ["cargo", "test", "--locked", "--all-features", "--test", "worker", "--"])
                    run_with_log([*command, CONTRACT, "--ignored", "--exact"], logs,
                                 env=dict(os.environ, DURO_CONTRACT_STATE="http://" + state))
                else:
                    run_with_log([sys.executable, ROOT / "execution/e2e/router.py", "--state", state,
                                  "--policy", scenario, "--artifacts", artifacts, "--bin-dir", args.bin_dir.resolve()], logs)
                check_history(container, logs, scenario)


if __name__ == "__main__":
    main()
