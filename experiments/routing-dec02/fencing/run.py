"""Exercise the order of object handoff and commit on a disposable PostgreSQL."""

import argparse
import json
import queue
import subprocess
import threading
import time
from contextlib import ExitStack
from pathlib import Path

IMAGE = (
    "postgres@sha256:0115267ab5a509022df9319c77be365cef335adb71556c75f60f5360ee247e71"
)
PSQL = [
    "psql",
    "-XqAt",
    "-h",
    "/var/run/postgresql",
    "-d",
    "postgres",
    "-U",
    "postgres",
    "-v",
    "ON_ERROR_STOP=1",
]
SCHEMA = """
CREATE TABLE object_state (
  id text PRIMARY KEY, worker text NOT NULL, epoch bigint NOT NULL, remaining integer NOT NULL
);
CREATE TABLE receipt (
  id text NOT NULL, request_id text NOT NULL, result integer NOT NULL, PRIMARY KEY (id, request_id)
);
"""
INITIAL = """
TRUNCATE receipt, object_state;
INSERT INTO object_state VALUES ('q','A',1,10);
"""
READ_OWNER = "SELECT worker, epoch FROM object_state WHERE id='q';"
TRANSFER = """
WITH moved AS (
  UPDATE object_state SET worker='B', epoch=2 WHERE id='q' AND worker='A' AND epoch=1 RETURNING id
) SELECT count(*) FROM moved;
"""
FINAL = """
SELECT worker, epoch, remaining, (SELECT count(*) FROM receipt),
       (SELECT result FROM receipt WHERE id='q' AND request_id='r')
FROM object_state WHERE id='q';
"""


def mutation(checked, worker_only=False):
    condition = " AND worker='A' AND epoch=1" if checked else ""
    if worker_only:
        condition = " AND worker='A'"
    return f"""
WITH applied AS (
  UPDATE object_state SET remaining=remaining-3 WHERE id='q'{condition}
  RETURNING id, remaining
), saved AS (
  INSERT INTO receipt (id, request_id, result) SELECT id, 'r', remaining FROM applied RETURNING id
)
SELECT (SELECT count(*) FROM applied), (SELECT count(*) FROM saved);
"""


def docker(*args):
    return subprocess.check_output(["docker", *args], text=True, timeout=60).strip()


class Session:
    def __init__(self, instance, label, trace):
        self.trace, self.label = trace, label
        self.ps = subprocess.Popen(
            ["docker", "exec", "-i", instance, *PSQL],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            bufsize=1,
            text=True,
        )
        self.lines = queue.Queue()
        threading.Thread(target=self.read, daemon=True).start()
        self.marker = 0

    def read(self):
        for line in self.ps.stdout:
            self.lines.put(line.rstrip("\n"))
        self.lines.put(None)

    def send(self, sql):
        self.marker += 1
        self.trace.write(f"\n[{self.label}] {sql.strip()}\n")
        self.ps.stdin.write(f"{sql}\n\\echo done-{self.marker}\n")
        self.ps.stdin.flush()

    def finish(self, expected=None):
        rows = []
        while True:
            line = self.lines.get(timeout=20)
            if line is None:
                raise RuntimeError(f"{self.label} terminated: {rows}")
            if line == f"done-{self.marker}":
                break
            self.trace.write(f"[{self.label}] -> {line}\n")
            rows.append(line)
        if expected is not None and rows != expected:
            raise AssertionError(f"{self.label}: {rows} != {expected}")
        return rows

    def run(self, sql, expected=None):
        self.send(sql)
        return self.finish(expected)

    def close(self):
        self.ps.stdin.close()
        self.ps.wait(timeout=20)


def wait_for_lock(observer, waiting_pid, blocking_pid):
    sql = f"SELECT {blocking_pid} = ANY(pg_blocking_pids({waiting_pid}));"
    limit = time.monotonic() + 10
    while time.monotonic() < limit:
        if observer.run(sql) == ["t"]:
            return
        time.sleep(0.02)
    raise RuntimeError(f"server did not report {waiting_pid} blocked by {blocking_pid}")


def run_cases(instance, trace):
    results = {}
    with ExitStack() as stack:
        old, move, observer = [
            Session(instance, label, trace) for label in ["A", "transfer", "observer"]
        ]
        for session in (old, move, observer):
            stack.callback(session.close)
            session.run(
                "SET statement_timeout='15s'; SET default_transaction_isolation='read committed';"
            )
            session.run("SHOW transaction_isolation;", ["read committed"])
        old_pid, move_pid = [
            int(s.run("SELECT pg_backend_pid();")[0]) for s in [old, move]
        ]
        observer.run(SCHEMA)
        for scenario in (
            "separate_read",
            "conditional_after_transfer",
            "transfer_holds_lock",
            "mutation_holds_lock",
            "same_worker_new_epoch_without_epoch_check",
            "same_worker_new_epoch_with_epoch_check",
        ):
            trace.write(f"\n**** {scenario} ****\n")
            observer.run(INITIAL)
            old.run("BEGIN;")
            old.run(READ_OWNER, ["A|1"])
            move.run("BEGIN;")
            blocker = None
            same_worker = scenario.startswith("same_worker")
            transfer_sql = (
                TRANSFER.replace("SET worker='B'", "SET worker='A'")
                if same_worker
                else TRANSFER
            )
            if scenario == "mutation_holds_lock":
                applied = old.run(mutation(True), ["1|1"])
                move.send(transfer_sql)
                wait_for_lock(observer, move_pid, old_pid)
                blocker = "old mutation blocks transfer"
                old.run("COMMIT;")
                move.finish(["1"])
                move.run("COMMIT;")
            else:
                move.run(transfer_sql, ["1"])
                checked = scenario != "separate_read"
                worker_only = scenario == "same_worker_new_epoch_without_epoch_check"
                wanted = ["0|0"] if checked and not worker_only else ["1|1"]
                if scenario == "transfer_holds_lock":
                    old.send(mutation(checked))
                    wait_for_lock(observer, old_pid, move_pid)
                    blocker = "transfer blocks old mutation"
                    move.run("COMMIT;")
                    applied = old.finish(wanted)
                else:
                    move.run("COMMIT;")
                    applied = old.run(
                        mutation(checked, worker_only=worker_only), wanted
                    )
                old.run("COMMIT;")
            changed, saved = map(int, applied[0].split("|"))
            owner = "A" if same_worker else "B"
            expected = f"{owner}|2|7|1|7" if changed else f"{owner}|2|10|0|"
            final = observer.run(FINAL, [expected])[0].split("|")
            results[scenario] = {
                "confirmed_wait": blocker,
                "transfer_rows": 1,
                "old_mutation_rows": changed,
                "receipt_rows": saved,
                "final_owner": final[0],
                "final_epoch": int(final[1]),
                "remaining": int(final[2]),
                "receipts": int(final[3]),
                "receipt_result": int(final[4]) if final[4] else None,
            }
    return results


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", type=Path, required=True)
    out = parser.parse_args().out.resolve()
    out.mkdir(parents=True, exist_ok=False)
    args = [
        "run",
        "--pull=never",
        "--detach",
        "--rm",
        "--network",
        "none",
        "--label",
        "duro.lab=postgres-epoch-20261202",
        "--tmpfs",
        "/var/lib/postgresql:rw",
        "-e",
        "POSTGRES_HOST_AUTH_METHOD=trust",
        IMAGE,
        "-c",
        "listen_addresses=",
        "-c",
        "fsync=on",
        "-c",
        "synchronous_commit=on",
    ]
    instance = docker(*args)
    if len(instance) != 64 or not all(c in "0123456789abcdef" for c in instance):
        raise RuntimeError(f"unexpected container id {instance!r}")
    try:
        # PID 1 becomes postgres only after the entrypoint finishes bootstrapping its temporary server.
        ready_deadline = time.monotonic() + 45
        while time.monotonic() < ready_deadline:
            if docker("exec", instance, "cat", "/proc/1/comm") == "postgres":
                check = subprocess.run(
                    [
                        "docker",
                        "exec",
                        instance,
                        "pg_isready",
                        "-q",
                        "-h",
                        "/var/run/postgresql",
                    ],
                    check=False,
                )
                if check.returncode == 0:
                    break
            time.sleep(0.15)
        else:
            raise RuntimeError("standalone PostgreSQL did not start")
        metadata = {
            "image": IMAGE,
            "docker": docker(
                "version", "--format", "{{.Client.Version}} / {{.Server.Version}}"
            ),
            "server": docker("exec", instance, *PSQL, "-c", "SELECT version();"),
            "psql": docker("exec", instance, "psql", "--version"),
            "container_network": docker(
                "inspect", "--format", "{{.HostConfig.NetworkMode}}", instance
            ),
            "port_bindings": json.loads(
                docker(
                    "inspect", "--format", "{{json .HostConfig.PortBindings}}", instance
                )
            ),
            "settings": docker(
                "exec",
                instance,
                *PSQL,
                "-c",
                """SELECT name||'='||setting FROM pg_settings WHERE name IN
            ('fsync','synchronous_commit','synchronous_standby_names','listen_addresses','default_transaction_isolation')
            ORDER BY name;""",
            ).splitlines(),
            "container_command": ["docker", *args],
            "seed": None,
            "starting_remaining": 10,
            "spend": 3,
        }
        if metadata["container_network"] != "none" or metadata["port_bindings"]:
            raise AssertionError("unexpected container network")
        with (out / "psql.log").open("w") as trace:
            results = run_cases(instance, trace)
    finally:
        docker("stop", "--timeout", "5", instance)
    if docker("ps", "-aq", "--filter", f"id={instance}"):
        raise RuntimeError("test container was not removed")
    metadata["test_container_removed"] = True
    (out / "environment.json").write_text(json.dumps(metadata, indent=2) + "\n")
    (out / "results.json").write_text(json.dumps(results, indent=2) + "\n")
    print(json.dumps(results, indent=2))


if __name__ == "__main__":
    main()
